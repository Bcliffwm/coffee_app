from flask import Flask, Response

app = Flask(__name__)

@app.route('/', methods=["GET"])
def landing_page():
    return "Welcome to the coffee guru app!"


if __name__ == "__main__":
    app.run(debug=True)