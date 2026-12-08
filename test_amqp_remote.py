import pika

try:
    creds = pika.PlainCredentials("guest", "guest")
    params = pika.ConnectionParameters(host="127.0.0.1", port=5672, credentials=creds)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    print("SUCCESS: AMQP Connected locally as guest:guest!")
    conn.close()
except Exception as e:
    print("FAILED:", e)
