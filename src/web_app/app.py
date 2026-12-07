from flask import Flask, Response
import sys, logging

app = Flask(__name__)

@app.route('/', methods=["GET"])
def landing_page():
    return "Welcome to the coffee guru app!"

@app.route('/data', methods=["GET"])
def data_landing_page():
    return "Welcome to the data landing page!"

@app.route('/data/products', methods=["GET"])
def get_products():
    return "Products go here!"

def main():
    app.run(debug=True)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    sys.exit(main())