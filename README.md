# Streaming Data Warehouse for User Interaction Analytics

This project demonstrates a complete, end-to-end data engineering pipeline designed to capture, process, and analyze user interactions from a real-time AI chatbot. It serves as a big data extension to the original [emotional support chatbot project](https://github.com/ShashankRaturi/Emotional-Support-Chatbot), built to gather historical data for long-term analytics.

The system showcases a modern two-speed architecture: a fast, synchronous path for user-facing interactions and a reliable, asynchronous path for large-scale data warehousing.

## Key Features

-   **Real-time Ingestion:** Uses **Apache Kafka** to reliably ingest high-volume streams of user interaction data without loss.
-   **Data Warehousing:** Leverages **Apache Hive** on top of HDFS to build a scalable, historical data warehouse.
-   **Optimized for Analytics:** Data is stored in the efficient **Parquet** format and partitioned by date to enable fast analytical queries.
-   **Decoupled Architecture:** The live chatbot application is completely decoupled from the backend analytics system, ensuring high availability and resilience.
-   **Persistent User Tracking:** Assigns a unique, persistent `user_id` to each user for tracking behavior across sessions.
-   **Comprehensive Data Model:** Captures `conversation_id`, `user_id`, raw text, predicted emotion, and a numerical `mood_score` to enable deep analytics on user sentiment and engagement.

---

## Architecture

The system is designed with two distinct data flows:

1.  **Real-time Interaction Path:** Handles the immediate user-chatbot conversation.
2.  **Asynchronous Analytics Path:** Handles the reliable collection and storage of historical data.

```
                                +----------+
                                |   User   |
                                +----+-----+
                                     |
                                     |(Sends Input & Receives Output)
                                     |
 +-------------------+      +--------v---------+      
 |   RNN/LLM Models  |----->|  Streamlit App   |
 | (Emotion/Response)|<-----| (producer_app.py)|
 +-------------------+      |                  |       
                            |  1. Processes    |      
                            |     request      |
                            |  2. Displays     |
                            |     response     |
                            |  3. Sends event  |
                            |     to Kafka     |
                            +--------+---------+
                                     |
                                     |(Sends JSON message)
                                     |
                            +--------v------------+                             +----------------------------+
                            |  Apache Kafka       |  (Consumer reads message)   |Python Consumer             |
                            | (Topic:             |<----------------------------|(consumer_app_hive-witer.py)| 
                            | user_interactions)  |                             +------------+---------------+
                            +--------+------------+                                          |
                                                                    (Inserts data into table)|
                                                                                             |
                                                                                    +--------v---------+
                                                                                    |   Apache Hive    |
                                                                                    | (Data Warehouse) |
                                                                                    +------------------+
```


---

## Technology Stack

-   **Data Ingestion:** Apache Kafka
-   **Data Warehouse:** Apache Hive, Hadoop HDFS
-   **Stream Processing:** Python
-   **AI & Machine Learning:**
    -   Emotion Prediction: Bidirectional LSTM (RNN)
    -   Response Generation: Google Gemini API
-   **Web Application:** Streamlit
-   **Python Libraries:** `kafka-python`, `pyhive`, `streamlit`, `streamlit-local-storage`

---
