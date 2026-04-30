# IoT Smart Campus Simulation System (Edge + Cloud Integrated)

##  Overview

The IoT Smart Campus Simulation System is a full-stack IoT-based simulation project that demonstrates real-world edge computing, cloud integration, and intelligent automation.

It simulates multiple campus rooms generating sensor data (temperature, occupancy, and CO2 levels), processes data locally at the edge, applies real-time rule-based automation, and uploads filtered data to Azure IoT Hub.

The system also includes asynchronous processing, local database storage, email alerting, and performance analytics reporting.

---

## 🚀Key Features

### IoT Sensor Simulation
- Simulates real-time sensor data for multiple rooms:
  - Temperature
  - Occupancy
  - CO2 levels

---

### Edge Computing & Local Processing
- Real-time rule engine for immediate decision making
- Automatic actuator simulation:
  - Fan control based on CO2 levels
  - AC activation based on temperature
  - Smart lighting control based on occupancy
- Local storage using:
  - CSV file logging
  - SQLite database (edge_data.db)

---

### Cloud Integration (Azure IoT Hub)
- Real-time data upload to Azure IoT Hub
- Data filtering mechanism to reduce unnecessary cloud traffic
- Failed upload logging for reliability

---

### Performance Optimization
- Multithreading using ThreadPoolExecutor for parallel room processing
- Asynchronous workers for:
  - Email notifications
  - Cloud uploads
  - File logging
- Queue-based task management for non-blocking execution

---

### Alert & Notification System
- Email alerts for:
  - High temperature (>30°C)
  - Poor air quality (CO2 > threshold)
- Background email processing (non-blocking)

---

### Air Quality Monitoring
- CO2-based air quality classification:
  - Excellent
  - Good
  - Moderate
  - Poor (Health Risk)
- Smart campus ventilation monitoring system

---

### Analytics & Reporting
- Generates comprehensive campus report:
  - Most/least occupied rooms
  - Temperature statistics
  - CO2 and air quality analysis
- Saves final report as `campus_report.txt`

---

### Optional MQTT Support
- MQTT client setup for alternative IoT communication protocol

---

## System Architecture


Sensor Simulation
↓
Edge Processing (Rule Engine + Actuators)
↓
Local Storage (CSV + SQLite)
↓
Data Filtering Layer
↓
Cloud Upload (Azure IoT Hub)
↓
Monitoring & Alerts (Email + Logs)


---

## Tech Stack

- Python 3
- Azure IoT Hub
- SQLite (Local Database)
- Pandas
- Paho MQTT
- SMTP Email Service
- Threading & Concurrent Futures
- CSV File Handling
- JSON Processing

---

## Project Structure


IoT-Smart-Campus/
│
├── main.py
├── edge_storage.csv
├── edge_data.db
├── alerts.log
├── campus_report.txt
├── failed_uploads.txt
├── .env
└── README.md


---

## Environment Variables (.env)

Create a `.env` file in the root directory:


AZURE_CONNECTION_STRING=your_azure_iot_hub_connection_string

SENDER_EMAIL=your_email@gmail.com

SENDER_PASSWORD=your_email_app_password
RECIPIENT_EMAIL=receiver_email@gmail.com


 Do NOT commit `.env` to GitHub.

---

## ⚙️ Installation & Setup

### 1. Clone the repository
```bash
git clone https://github.com/your-username/IoT-Smart-Campus.git
cd IoT-Smart-Campus
2. Install dependencies
pip install -r requirements.txt
3. Configure environment variables

Create a .env file and add required credentials.

4. Run the project
python main.py
📊 Sample Output
--- Cycle 1 ---
Logged: CSA | Temp=28C | Occupancy=45 | CO2=650ppm (Good)
ACTUATOR: CSA_fan turned ON
Uploaded to Azure IoT Hub: CSA
Email alert sent: High Temperature in CSA
📈 Performance Highlights
✔ Parallel processing of multiple rooms
✔ Reduced cloud usage via intelligent data filtering
✔ Real-time edge decision making
✔ Asynchronous non-blocking system design
✔ Scalable IoT simulation architecture
🎯 Learning Outcomes

This project demonstrates:

IoT system design (Edge + Cloud architecture)
Multithreading and asynchronous programming in Python
Real-time rule-based automation systems
Cloud integration (Azure IoT Hub)
Database integration (SQLite)
Scalable system design principles
👨‍💻 Author

Kasunika Lakmali
Computer Science Student
IoT | Cloud Computing | Software Engineering

📌 Future Improvements
Add real dashboard (React / Streamlit)
Integrate machine learning for predictive analytics
Deploy full system on cloud (Azure/AWS)
Add real hardware support (Raspberry Pi sensors)
⭐ If you like this project

Give it a ⭐ on GitHub and feel free to contribute!


---

If you want next step, I can also:
- 🔥 Write your **CV project description (1–2 lines recruiter style)**
- 🔥 Help you **make this project “internship level” with 2–3 upgrades**
- 🔥 Or design a **GitHub profile that looks professional for jobs**

Just tell me 👍
