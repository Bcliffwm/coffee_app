from flask import Flask, jsonify
import sys, logging

from src.utils.comms import read_table

app = Flask(__name__)

@app.route('/', methods=["GET"])
def landing_page():
    return "Welcome to the coffee guru app!"

@app.route('/data', methods=["GET"])
def data_landing_page():
    return "Welcome to the data landing page!"

@app.route('/data/products', methods=["GET"])
def get_products():
    products_data = read_table('products')
    if products_data is None:
        return jsonify({"error: Products data issue}"}), 404
    return jsonify([dict(row) for row in products_data])

def main():
    app.run(debug=True)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    sys.exit(main())