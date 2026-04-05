"""
IoT Smart Campus Simulation with REAL Azure IoT Hub
- Optimized with multithreading for parallel processing
- Simulates sensor data (temperature, occupancy, CO2)
- Logs locally (edge_storage.csv AND SQL database)
- Rule engine: alerts if temperature > 30°C or CO2 > 1000ppm
- Local immediate actuator control
- Uploads data to REAL Azure IoT Hub (with data filtering)
- Sends email notifications for critical alerts (async)
- Generates report (most/least occupied rooms, highest/lowest temperature, air quality stats)
- Now with user-controlled stopping
"""

import csv
import random
import time
import os
import pandas as pd
import json
from datetime import datetime
from azure.iot.device import IoTHubDeviceClient, Message
import threading
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue

# =========================
# NEW IMPORTS
# =========================
import sqlite3  # For local database
import paho.mqtt.client as mqtt  # For MQTT support

# =========================
# CONFIGURATION (From .env file - Only sensitive data)
# =========================
import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Azure IoT Hub Configuration (Sensitive - from .env)
AZURE_CONNECTION_STRING = os.getenv("AZURE_CONNECTION_STRING")

# Email Configuration (Sensitive - from .env)
SENDER_EMAIL = os.getenv("SENDER_EMAIL")
SENDER_PASSWORD = os.getenv("SENDER_PASSWORD")
RECIPIENT_EMAIL = os.getenv("RECIPIENT_EMAIL")

# =========================
# APPLICATION SETTINGS (Non-sensitive - keep in code)
# =========================
SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587
rooms = ["CSA", "CUL_1&2", "CUL_4&3", "CSL", "Study_Hall"]
EDGE_FILE = "edge_storage.csv"
ALERT_FILE = "alerts.log"

# CO2 levels reference (in ppm - parts per million)
CO2_BASELINE = 400
CO2_GOOD = 600
CO2_MODERATE = 1000
CO2_POOR = 2000

# Global flag to control the simulation
running = True

# Thread-safe queues for async operations
email_queue = queue.Queue()
azure_queue = queue.Queue()
log_queue = queue.Queue()

# NEW: Track last uploaded data for filtering
last_uploaded_data = {}

# =========================
# NEW: Local SQL Database Functions
# =========================
def setup_local_db():
    """Setup local SQLite database for edge storage"""
    conn = sqlite3.connect('edge_data.db')
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS sensor_data
                 (timestamp TEXT, room TEXT, temperature REAL, 
                  occupancy INTEGER, co2 INTEGER, uploaded INTEGER DEFAULT 0)''')
    conn.commit()
    conn.close()
    print("Local SQL database setup complete")

def save_to_local_db(timestamp, room, temperature, occupancy, co2):
    """Save data to local SQL database"""
    conn = sqlite3.connect('edge_data.db')
    c = conn.cursor()
    c.execute('''INSERT INTO sensor_data (timestamp, room, temperature, occupancy, co2)
                 VALUES (?, ?, ?, ?, ?)''', 
                 (timestamp, room, temperature, occupancy, co2))
    conn.commit()
    conn.close()

# =========================
# NEW: MQTT Client Functions (Optional)
# =========================
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("Connected to MQTT broker")
    else:
        print(f"Failed to connect to MQTT broker, return code {rc}")

def on_message(client, userdata, msg):
    print(f"Received message: {msg.payload.decode()} on topic {msg.topic}")

def setup_mqtt_client():
    """Setup MQTT client as alternative to HTTP"""
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    try:
        client.connect("azure-iot-hub-url", 8883)  # Replace with actual URL
        client.loop_start()
        return client
    except Exception as e:
        print(f"MQTT connection failed: {e}")
        return None

# =========================
# NEW: Local Rule Engine for Immediate Action
# =========================
def control_actuator(device, action):
    """Simulate controlling physical devices"""
    print(f"ACTUATOR: {device} turned {action}")
    # In real implementation, this would control GPIO pins on Raspberry Pi

def check_local_rules(temperature, co2, occupancy, room):
    """Immediate local actions based on rules"""
    # Immediate fan control if CO2 is high
    if co2 > CO2_MODERATE:
        control_actuator(f'{room}_fan', 'ON')
    if temperature > 30:
        control_actuator(f'{room}_ac', 'ON')
    if occupancy == 0:
        control_actuator(f'{room}_lights', 'OFF')
    else:
        control_actuator(f'{room}_lights', 'ON')

# =========================
# NEW: Data Filtering - Reduce Cloud Uploads
# =========================
def should_upload_to_cloud(current_data, room):
    """Only upload to cloud if change is significant"""
    global last_uploaded_data
    
    # If no previous data for this room, upload
    if room not in last_uploaded_data:
        last_uploaded_data[room] = current_data
        return True
    
    last_data = last_uploaded_data[room]
    
    # Check if change is significant
    temp_diff = abs(current_data['temperature'] - last_data['temperature'])
    co2_diff = abs(current_data['co2'] - last_data['co2'])
    occupancy_changed = current_data['occupancy'] != last_data['occupancy']
    
    # Only upload if change exceeds thresholds
    should_upload = temp_diff > 1 or co2_diff > 50 or occupancy_changed
    
    if should_upload:
        last_uploaded_data[room] = current_data
        
    return should_upload

# Initialize REAL IoT Hub client
try:
    iot_client = IoTHubDeviceClient.create_from_connection_string(AZURE_CONNECTION_STRING)
    iot_client.connect()
    print("Successfully connected to Azure IoT Hub")
except Exception as e:
    print(f"Azure IoT Hub connection failed: {e}")
    iot_client = None

# Ensure edge storage exists with new CO2 column
if not os.path.exists(EDGE_FILE):
    with open(EDGE_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["timestamp", "room", "temperature", "occupancy", "co2"])

# =========================
# FUNCTION: Async Email Worker
# =========================
def email_worker():
    """Background worker to send emails asynchronously"""
    while running or not email_queue.empty():
        try:
            # Check if we should stop immediately
            if not running and email_queue.empty():
                break
                
            alert_subject, alert_body = email_queue.get(timeout=1.0)
            send_email_alert(alert_subject, alert_body)
            email_queue.task_done()
        except queue.Empty:
            if not running:  # Exit if stopped and queue is empty
                break
            continue
        except Exception as e:
            print(f"Email worker error: {e}")

# =========================
# FUNCTION: Async Azure Upload Worker
# =========================
def azure_worker():
    """Background worker to upload to Azure asynchronously"""
    while running or not azure_queue.empty():
        try:
            # Check if we should stop immediately
            if not running and azure_queue.empty():
                break
                
            message_data = azure_queue.get(timeout=1.0)
            upload_to_azure(message_data)
            azure_queue.task_done()
        except queue.Empty:
            if not running:  # Exit if stopped and queue is empty
                break
            continue
        except Exception as e:
            print(f"Azure worker error: {e}")

# =========================
# FUNCTION: Async Log Worker
# =========================
def log_worker():
    """Background worker to handle file logging asynchronously"""
    while running or not log_queue.empty():
        try:
            # Check if we should stop immediately
            if not running and log_queue.empty():
                break
                
            log_type, data = log_queue.get(timeout=1.0)
            if log_type == "sensor":
                with open(EDGE_FILE, "a", newline="") as f:
                    writer = csv.writer(f)
                    writer.writerow(data)
            elif log_type == "alert":
                with open(ALERT_FILE, "a") as f:
                    f.write(data + "\n")
            log_queue.task_done()
        except queue.Empty:
            if not running:  # Exit if stopped and queue is empty
                break
            continue
        except Exception as e:
            print(f"Log worker error: {e}")

# =========================
# FUNCTION: Send Email Alert
# =========================
def send_email_alert(alert_subject, alert_body):
    """Sends an email notification for critical alerts."""
    try:
        msg = MIMEMultipart()
        msg['From'] = SENDER_EMAIL
        msg['To'] = RECIPIENT_EMAIL
        msg['Subject'] = f"[IoT Smart Campus Alert] {alert_subject}"
        msg.attach(MIMEText(alert_body, 'plain'))

        server = smtplib.SMTP(SMTP_SERVER, SMTP_PORT)
        server.starttls()
        server.login(SENDER_EMAIL, SENDER_PASSWORD)
        text = msg.as_string()
        server.sendmail(SENDER_EMAIL, RECIPIENT_EMAIL, text)
        server.quit()
        print(f"Email alert sent: {alert_subject}")
    except Exception as e:
        print(f"Failed to send email: {e}")

# =========================
# FUNCTION: Upload to Azure
# =========================
def upload_to_azure(message_data):
    """Upload data to Azure IoT Hub"""
    try:
        message = Message(json.dumps(message_data))
        message.content_encoding = "utf-8"
        message.content_type = "application/json"
        iot_client.send_message(message)
        print(f"Uploaded to Azure IoT Hub: {message_data['room']}")
    except Exception as e:
        print(f"Upload failed: {e}")
        # Save failed data for retry later
        with open("failed_uploads.txt", "a") as f:
            f.write(f"{message_data['timestamp']},{message_data['room']},{message_data['temperature']},{message_data['occupancy']},{message_data['co2']}\n")

# =========================
# FUNCTION: Listen for user input to stop
# =========================
def listen_for_stop():
    global running
    print("\nPress 'q' then Enter to stop the simulation...")
    while running:
        user_input = input().lower()
        if user_input == 'q':
            running = False
            print("Stopping simulation after current cycle...")
            
            # CLEAR THE QUEUES TO STOP PENDING OPERATIONS
            while not email_queue.empty():
                try:
                    email_queue.get_nowait()
                    email_queue.task_done()
                except queue.Empty:
                    break
            while not azure_queue.empty():
                try:
                    azure_queue.get_nowait()
                    azure_queue.task_done()
                except queue.Empty:
                    break
            while not log_queue.empty():
                try:
                    log_queue.get_nowait()
                    log_queue.task_done()
                except queue.Empty:
                    break
            break

# =========================
# FUNCTION: Simulate CO2 Level based on occupancy
# =========================
def simulate_co2_level(occupancy, current_co2):
    if occupancy == 0:
        return max(CO2_BASELINE, current_co2 - random.randint(20, 50))
    else:
        co2_increase = occupancy * random.randint(15, 25)
        return current_co2 + co2_increase

# =========================
# FUNCTION: Get air quality status
# =========================
def get_air_quality_status(co2_level):
    if co2_level <= CO2_GOOD:
        return "Excellent"
    elif co2_level <= CO2_MODERATE:
        return "Good"
    elif co2_level <= CO2_POOR:
        return "Moderate - Need Ventilation"
    else:
        return "Poor - Health Risk"

# =========================
# FUNCTION: Process Single Room (Parallelizable)
# =========================
def process_room(room, room_co2_levels):
    """Process data for a single room - designed for parallel execution"""
    temperature = random.randint(20, 35)
    occupancy = random.randint(0, 100)
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    # Simulate CO2 level based on occupancy
    co2_level = simulate_co2_level(occupancy, room_co2_levels[room])
    room_co2_levels[room] = co2_level
    
    air_quality = get_air_quality_status(co2_level)

    # NEW: Save to local SQL database
    save_to_local_db(timestamp, room, temperature, occupancy, co2_level)
    
    # NEW: Check local rules for immediate action
    check_local_rules(temperature, co2_level, occupancy, room)

    # Async log sensor data
    log_queue.put(("sensor", [timestamp, room, temperature, occupancy, co2_level]))
    
    print(f"Logged: {room} | Temp={temperature}C | Occupancy={occupancy} | CO2={co2_level}ppm ({air_quality})")

    # Rule engine with async operations
    if temperature > 30:
        alert_msg = f"ALERT: {room} exceeded 30C ({temperature}C)"
        print(alert_msg)
        # Async email alert
        email_body = f"Time: {timestamp}\nRoom: {room}\nIssue: High Temperature.\nReading: {temperature}C\n\nAction: Check cooling system."
        email_queue.put((f"High Temperature in {room}", email_body))
        # Async log alert
        log_queue.put(("alert", f"{timestamp} {alert_msg}"))
        
    if co2_level > CO2_MODERATE:
        severity = "CRITICAL" if co2_level > CO2_POOR else "WARNING"
        alert_msg = f"{severity}: {room} air quality (CO2: {co2_level}ppm)"
        print(alert_msg)
        # Async email alert
        email_body = f"Time: {timestamp}\nRoom: {room}\nIssue: Poor Air Quality.\nReading: {co2_level}ppm\nStatus: {air_quality}\n\nAction: Ventilate room."
        email_queue.put((f"{severity}: Air Quality in {room}", email_body))
        # Async log alert
        log_queue.put(("alert", f"{timestamp} {alert_msg}"))

    # Prepare data for Azure upload
    message_data = {
        "timestamp": timestamp,
        "room": room,
        "temperature": temperature,
        "occupancy": occupancy,
        "co2": co2_level,
        "air_quality": air_quality
    }

    # NEW: Data filtering - only upload if significant change
    if should_upload_to_cloud(message_data, room):
        azure_queue.put(message_data)
    else:
        print(f"No significant change - Skipping Azure upload: {room}")
    
    return room_co2_levels

# =========================
# FUNCTION: Simulate Sensor Data (Parallel)
# =========================
def simulate_sensor_data():
    """Generate sensor data for all rooms in parallel"""
    room_co2_levels = {room: CO2_BASELINE for room in rooms}
    
    # Use ThreadPoolExecutor for parallel processing
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = []
        for room in rooms:
            if not running:
                break
            # Submit each room for parallel processing
            future = executor.submit(process_room, room, room_co2_levels.copy())
            futures.append(future)
        
        # Wait for all rooms to complete
        for future in as_completed(futures):
            try:
                result = future.result()
                room_co2_levels.update(result)
            except Exception as e:
                print(f"Error processing room: {e}")

# =========================
# FUNCTION: Generate Report
# =========================
def generate_report():
    """Analyze edge data and generate a summary report"""
    try:
        # Wait for all async operations to complete with timeout
        try:
            email_queue.join(timeout=5.0)
        except Exception:
            print("Email queue timeout - continuing with report")
        
        try:
            azure_queue.join(timeout=5.0)
        except Exception:
            print("Azure queue timeout - continuing with report")
            
        try:
            log_queue.join(timeout=5.0)
        except Exception:
            print("Log queue timeout - continuing with report")
        
        df = pd.read_csv(EDGE_FILE)

        # Basic statistics
        most_occupied = df.groupby("room")["occupancy"].sum().idxmax()
        least_occupied = df.groupby("room")["occupancy"].sum().idxmin()
        highest_temp = df["temperature"].max()
        lowest_temp = df["temperature"].min()
        avg_temp = df["temperature"].mean()
        
        # CO2 statistics
        highest_co2 = df["co2"].max()
        avg_co2 = df["co2"].mean()
        poorest_air_room = df.groupby("room")["co2"].max().idxmax()
        poorest_air_quality = df.groupby("room")["co2"].max().max()
        
        # Get overall air quality status
        overall_quality = get_air_quality_status(avg_co2)

        print("\n" + "="*50)
        print("        IoT SMART CAMPUS ANALYSIS REPORT")
        print("="*50)
        print(f"Most occupied room: {most_occupied}")
        print(f"Least occupied room: {least_occupied}")
        print(f"Highest temperature: {highest_temp}C")
        print(f"Lowest temperature: {lowest_temp}C")
        print(f"Average temperature: {avg_temp:.1f}C")
        print(f"\n--- Air Quality Report ---")
        print(f"Highest CO2 level: {highest_co2}ppm")
        print(f"Average CO2 level: {avg_co2:.1f}ppm")
        print(f"Overall air quality: {overall_quality}")
        print(f"Room needing attention: {poorest_air_room} ({poorest_air_quality}ppm)")

        # Save comprehensive report
        with open("campus_report.txt", "w") as f:
            f.write("IoT SMART CAMPUS COMPREHENSIVE REPORT\n")
            f.write("="*50 + "\n")
            f.write(f"Generated on: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")
            f.write(f"1. Most occupied room: {most_occupied}\n")
            f.write(f"2. Least occupied room: {least_occupied}\n")
            f.write(f"3. Highest temperature: {highest_temp}C\n")
            f.write(f"4. Lowest temperature: {lowest_temp}C\n")
            f.write(f"5. Average temperature: {avg_temp:.1f}C\n\n")
            f.write("AIR QUALITY ANALYSIS:\n")
            f.write(f"6. Highest CO2 level: {highest_co2}ppm\n")
            f.write(f"7. Average CO2 level: {avg_co2:.1f}ppm\n")
            f.write(f"8. Overall air quality: {overall_quality}\n")
            f.write(f"9. Room needing ventilation: {poorest_air_room} ({poorest_air_quality}ppm)\n")
            
    except Exception as e:
        print(f"Error generating report: {e}")

# =========================
# MAIN SIMULATION LOOP
# =========================
if __name__ == "__main__":
    try:
        # NEW: Setup local database
        setup_local_db()
        
        # NEW: Setup MQTT client (optional)
        mqtt_client = setup_mqtt_client()
        
        # Start background workers
        email_thread = threading.Thread(target=email_worker, daemon=True)
        azure_thread = threading.Thread(target=azure_worker, daemon=True)
        log_thread = threading.Thread(target=log_worker, daemon=True)
        
        email_thread.start()
        azure_thread.start()
        log_thread.start()
        
        # Start user input listener
        stop_thread = threading.Thread(target=listen_for_stop, daemon=True)
        stop_thread.start()
        
        print("Starting optimized IoT Smart Campus Simulation...")
        print("Using parallel processing for faster execution")
        print("Local SQL database and rule engine enabled")
        
        cycle_count = 0
        while running:
            cycle_count += 1
            print(f"\n--- Cycle {cycle_count} ---")
            simulate_sensor_data()
            time.sleep(2)  # Reduced wait time since processing is faster

        generate_report()
        print("\nSimulation completed. All data processed efficiently.")
        
    except KeyboardInterrupt:
        print("\nSimulation interrupted by user...")
        running = False
        generate_report()
        
    finally:
        running = False
        # Clear all queues to prevent pending operations
        while not email_queue.empty():
            try:
                email_queue.get_nowait()
                email_queue.task_done()
            except queue.Empty:
                break
                
        while not azure_queue.empty():
            try:
                azure_queue.get_nowait()
                azure_queue.task_done()
            except queue.Empty:
                break
                
        if iot_client:
            iot_client.disconnect()
            print("Disconnected from Azure IoT Hub")
            
            
            
"""
create .env 

# Azure IoT Hub Configuration (SENSITIVE)
AZURE_CONNECTION_STRING= add azure connect string 

# Email Configuration (SENSITIVE)
SENDER_EMAIL=add sender email 
SENDER_PASSWORD=add email passward
RECIPIENT_EMAIL=add reciever email
"""