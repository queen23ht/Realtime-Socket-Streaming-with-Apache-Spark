import json
import socket 
import time 
import pandas as pd

def send_data_over_socket(file_path, host='127.0.0.1', port=9999, chunk_size = 2):
    # Socket server setup - commented for now
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind((host, port))
    s.listen(1)
    print(f"Listening for connections on {host}:{port}")

    conn, address = s.accept()
    print(f"Connection from {address}")
    
    last_send_index = 0
    try:
        with open(file_path,'r') as file:
            for _ in range(last_send_index):
                next(file)

            records = []
            for line in file:
                records.append(json.loads(line))
                if len(records) == chunk_size:
                    chunk = pd.DataFrame(records)
                    print(chunk)
                    for record in chunk.to_dict(orient='records'):
                        serialize_data = json.dumps(record).encode('utf-8')
                        conn.send(serialize_data + b'\n')
                        time.sleep(5)
                        last_send_index += 1

                    records = []
    except (BrokenPipeError,ConnectionResetError):
        print('Connection Disconnected !')
    finally:
        conn.close()
        print('Connection closed.')

if __name__ == '__main__':
    send_data_over_socket("/Users/tvq/Documents/Python/RealTime/src/datasets/yelp_academic_dataset_review.json")