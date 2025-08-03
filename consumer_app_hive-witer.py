import json
from kafka import KafkaConsumer
from pyhive import hive
from datetime import datetime

# connect to hive
# make sure hiveserver2 is running(default 10000)
try:
    conn = hive.connect(host='localhost' , port = 10000)
    cursor = conn.cursor()
    print("Connected to hive")

except Exception as e:
    print(f"Could not connect to hive. Please check hiveserver2 once.\n{e}")
    exit()


# connect to kafka
# this consumer will listen to 'user_interactions' topic for new message
try:
    consumer = KafkaConsumer(
        'user_interactions',
        bootstrap_servers = 'localhost:9092',
        auto_offset_reset = 'earliest', # start reading at the earliest message
        group_id = 'hive_wirter_group',
        value_deserializer =  lambda value : json.loads(value.decode('utf-8'))
    )
    print("Connected to kafka.Waiting for messages....")
except Exception as e:
    print(f"Could not connect to kafka , please check whether its running or not.\n{e}")
    exit()



# processing loop -> it will run forever , listening for messages
for message in consumer:

    try :
        # extract data from kafka message
        interaction = message.value
        print(f"messge received : {interaction}")



        # manually replacing the single quote(') with back-slash escaped single quote(\')
        # in order to prevent hive from mis-interpreting single quotes as end of string
        clean_input = interaction['input_text'].replace("'" , "\\'")
        clean_response = interaction['generated_response'].replace("'" , "\\'")

        # extract the date part from timestamp , for partitioning
        interaction_date = datetime.fromisoformat(interaction['interaction_timestamp']).strftime('%Y-%m-%d')


        # the SQL query to insert into the partitioned table
        insert_query = f"""
        INSERT INTO TABLE big_data_project.user_interactions PARTITION (interaction_date='{interaction_date}')
        VALUES(
            '{interaction['user_id']}',
            '{interaction['conversation_id']}',
            '{clean_input}',
            '{interaction['detected_emotion']}',
            '{interaction['mood_score']}',
            '{clean_response}',
            '{interaction['interaction_timestamp']}'
        )
        """

        # execute the query to insert data into hive
        cursor.execute(insert_query) 
        print(f"successfully inserted the record for conversation_id : {interaction['conversation_id']} in hive.")

    except Exception as e:
        print(f"Could not insert record into hive.\n{e}")

