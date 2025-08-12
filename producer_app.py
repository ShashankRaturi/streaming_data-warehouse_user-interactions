import streamlit as st
from gemini_predict import predict_emotion
from gemini_response import generate_empathetic_response
import matplotlib.pyplot as plt
from kafka import KafkaProducer
import json
from datetime import datetime
import uuid
from streamlit_local_storage import LocalStorage


# ID management

# initialize local storage object
local_storage = LocalStorage()

# Handling Persistent USER ID using URL parameters
user_id = local_storage.getItem("user_id")

if not user_id:
    # no user_id in local storage => this is a new user
    user_id = str(uuid.uuid4())
    # set the user_id in local storage for Persistance , so that same user can be recognised , even in new conversation or on any other day as well
    local_storage.setItem('user_id' , user_id)

# handling session specific conversation id
if "conversation_id" not in st.session_state:
    st.session_state.conversation_id = str(uuid.uuid4()) # Create a new ID for a new conversation


# Initialize kafka producer
try:
    producer = KafkaProducer(
        bootstrap_servers = 'localhost:9092',
        value_serializer = lambda value : json.dumps(value).encode('utf-8')
    )
    kafka_available = True
except Exception as  e:
    kafka_available = False
    st.error(f"Kafka Connection failed...{e}")




# Initialize session state to store predicted emotions
if "emotions" not in st.session_state:
    st.session_state.emotions = []

st.set_page_config(page_title="Emotion Support Bot", layout="centered")
st.title("Empathetic Emotion-Aware Chatbot")
st.markdown("Enter how you're feeling and receive a thoughtful response.")

# User input box
user_input = st.text_area("Your Message", height=200)

# process on button click
if st.button("Generate Response"):
    if user_input.strip():
        with st.spinner("Please wait , while we analyzing..."):
            
            # predict emotion
            emotion = predict_emotion(user_input)

            # generate response
            response = generate_empathetic_response(user_input , emotion ,max_new_tokens = 60)

        # save emotion
        st.session_state.emotions.append(emotion)

        # Display output
        st.markdown(f"**Predicted Emotion:** `{emotion}`")
        st.markdown("### 💬 Empathetic Response:")
        st.success(response)


        
        ######## sending data to kafka
        if kafka_available:
            try:
                # map emotion to numerical score

                # the emotions across which our model is trained
                # ['depressed', 'regret', 'fearful', 'angry', 'disgusted', 'sad', 'surprised', 'happy', 'neutral']

                # based on this , lets give the emotions score
                emotion_to_score = {
                    'happy' : 2, # strong positive
                    'surprised' : 1, # mild positive
                    'neutral' : 0, # neutral
                    'sad' : -1, # negative
                    'regret':-1,
                    'fearful':-1,
                    'depressed': -2, # strongly negative
                    'angry': -2,
                    'disgusted': -2
                }

                mood_score = emotion_to_score.get(emotion.lower() , 0)

                # creating the kafka message
                message = {
                    "user_id" : user_id,
                    "conversation_id" : st.session_state.conversation_id,
                    "input_text" : user_input,
                    "detected_emotion" : emotion,
                    "mood_score" : mood_score,
                    "generated_response" : response,
                    "interaction_timestamp" : datetime.now().isoformat()
                }

                # send the message
                producer.send(topic = 'user_interactions' , value = message)
                producer.flush()
                st.info("Data sent to the kafka successfully")

            except Exception as e:
                st.warning(f"Could not send data to Kafka: {e}")


    else:
        st.warning("Please enter a message before generating a response.")


# Handle End of Conversation
if st.button("End Conversation and Show Mood Graph"):
    if st.session_state.emotions:
        # Create a simple graph
        fig, ax = plt.subplots(figsize=(10, 4))
        ax.plot(range(1, len(st.session_state.emotions) + 1),
                st.session_state.emotions,
                marker='o', linestyle='-', color='teal')
        ax.set_title("Mood Variation During Conversation")
        ax.set_xlabel("Message Index")
        ax.set_ylabel("Predicted Emotion")
        ax.set_yticks(range(len(set(st.session_state.emotions))))
        ax.set_yticklabels(list(set(st.session_state.emotions)))
        ax.grid(True)

        st.pyplot(fig)


        # to start new conversation next time
        del st.session_state.conversation_id
        st.session_state.emotions = [] # Clear all the emotions
        st.info("Conversation ended. The next message will start a new conversation.")
        
    else:
        st.info("No messages yet to show a mood graph.")