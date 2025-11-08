# ⚽ Live Sports Scoring Platform (VAR-Enabled)

## 🧩 Overview
This project implements a **distributed real-time sports score system** integrating **Apache Kafka** and **RabbitMQ** within a Docker Compose environment.  
It simulates live football match updates — including *goals, fouls, VAR checks, and goal annulments* — with full event reconciliation and notification distribution.

The system demonstrates the **hybrid use of Kafka (immutable log)** and **RabbitMQ (real-time actions)**, applying enterprise-grade architecture concepts.

---

## 🎯 Objectives
- **Kafka as Log System (Source of Truth):**  
  Maintains an immutable history of match events using `match_id` as the key to preserve order.
- **RabbitMQ as Action Broker:**  
  Routes notifications and executes business commands (alerts, suspending bets, etc.).
- **State Reconciliation:**  
  When a goal is annulled, the system updates and republishes the corrected state automatically.
- **Microservice Architecture:**  
  Designed to simulate event-driven communication and distributed coordination.

---

## 🧠 System Architecture
The architecture separates three key layers:

| Layer | Purpose | Technology |
|-------|----------|-------------|
| **Event Log** | Immutable stream of match events | Apache Kafka |
| **State & Logic** | Stateful processing and reconciliation | `match_state_service` |
| **Action & Notification** | Real-time alerts, dashboard updates, and commands | RabbitMQ |

---

## 🏗️ Microservices (7 Total)

| Service | Type | Description |
|----------|------|-------------|
| **live_feed_producer** | Kafka Producer | Generates random football events (GOAL, FOUL, VAR_CHECK, etc.). |
| **match_state_service** | Kafka Consumer / RabbitMQ Producer | Maintains the current match score, reconciles annulled goals, and publishes updates. |
| **dashboard_backend** | RabbitMQ Consumer | Sends live scores to a simulated dashboard (WebSocket). |
| **notification_backend** | RabbitMQ Consumer | Simulates user notifications for goals and VAR decisions. |
| **betting_suspension_service** | Kafka Consumer / RabbitMQ Producer | Handles betting suspension logic based on match events. |
| **betting_worker** | RabbitMQ Consumer | Executes betting commands (Suspend/Resume bets). |
| **historical_archiver** | Kafka Consumer | Archives match events for historical purposes (simulated). |

---

## 🔄 Data Flow Example (VAR Scenario)

1. `live_feed_producer` sends a **GOAL** event to Kafka.
2. `match_state_service` consumes it, updates the score, and publishes:
   - `score.match_123` to RabbitMQ (Topic Exchange)
   - `¡GOL DEL EQUIPO LOCAL!` to RabbitMQ (Fanout Exchange)
3. `dashboard_backend` updates the live score.
4. `notification_backend` prints the goal alert.
5. `betting_suspension_service` sends a "SUSPEND_BETS" command to RabbitMQ.
6. After 20 seconds, a **GOAL_ANNULLED** event is sent.
7. `match_state_service` reconciles the state (0-0), republishes the corrected score and alert.
8. All consumers update accordingly — dashboard, notifications, and betting system.

---

## 🧱 Project Structure

