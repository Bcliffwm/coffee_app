from flask import Flask, jsonify, render_template, Response
import sys, logging

from src.utils.comms import read_table
from src.kafka.consumer import stream_kafka_messages

app = Flask(__name__)

@app.route('/', methods=["GET"])
def landing_page():
    return render_template('index.html')

@app.route('/data', methods=["GET"])
def data_landing_page():
    return render_template('data.html')

@app.route('/data/products', methods=["GET"])
def get_products():
    products_data = read_table('products')
    if products_data is None:
        return jsonify({"error: Products data issue}"}), 404
    return jsonify([
    {k: list(v) if isinstance(v, set) else v for k, v in dict(row).items()}
    for row in products_data
]), 200

@app.route('/data/users', methods=["GET"])
def get_users():
    users_data = read_table('users')
    if users_data is None:
        return jsonify({"error: Users data issue"}), 404
    return jsonify([{k: list(v) if isinstance(v, set) else v for k, v in dict(row).items()}
                    for row in users_data]), 200

@app.route('/data/metadata', methods=["GET"])
def get_search_metadata():
    search_metadata = read_table("search_metadata")
    if search_metadata is None:
        return jsonify({"error: search metadata data issue"}), 404
    return jsonify([{k: list(v) if isinstance(v, set) else v for k, v in dict(row).items()}
                    for row in search_metadata]), 200

@app.route('/stream', methods=["GET"])
def get_streaming_data():
    return Response(stream_kafka_messages(), mimetype='text/event-stream')

@app.route('/live', methods=['GET'])
def stream_page():
    return render_template('stream.html')

def main():
    app.run(debug=True)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    sys.exit(main())