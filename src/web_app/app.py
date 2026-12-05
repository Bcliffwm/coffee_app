from flask import Flask, Response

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
if __name__ == "__main__":
    app.run(debug=True)