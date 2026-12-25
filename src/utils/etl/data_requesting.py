import requests
import json
import logging

# Default Global parameter for this script
serpapi_json_url_base = "https://serpapi.com/search.json?engine="

amazon_data_file = "./data/raw/amazon_streaming_data_raw.json"

google_data_file = './data/raw/google_streaming_data_raw.json'
google_locations = ['None,Piedmont,Italy', 'Tokyo,Japan', 'Bogota,Colombia']

# I want a URL builder for generating the raw JSON for my project
def build_serpapi_json_url(*params):
    """
    params guide:
    0 - engine of serpapi url (google, amazon, etc.)
    1 & onward - Any parameters based on the API used for the product call

    Output: a URL string to send to requests to fetch data from serpapi
    """

    engine_decision_plan = {
        'amazon': {'url': f"{serpapi_json_url_base}{params[0]}&{params[1]}&{params[2]}",
                   'params': ['k', 'amazon_domain']},
        'google_shopping': {'url': f"{serpapi_json_url_base}{params[0]}&{params[1]}&{params[2]}",
                           'params': ['location', 'q']},
    }

    # prevent any malformatted URLs from hitting requests
    parsed_params = [param[:param.find('=')] for param in params[1:]]
    if parsed_params != engine_decision_plan.get(params[0]).get('params'):
        return 'Malformatted URL'
    else:
        # build url from here:
        return engine_decision_plan.get(params[0]).get('url')

# Requesting data from serpapi
def fetch_coffee_page(url, page_num=None):
    if page_num is not None:
        url = url + f"&page_num={page_num}"
    try:
        return requests.get(url).json()
    except Exception as e:
        print(f"Issue writing streaming data: {e}")

def fetch_all_coffee_pages(url):
    while url:
        payload = fetch_coffee_page(url)
        if payload is None:
            return

        yield payload

        pagination = payload.get("serpapi_pagination") or {}
        url = pagination.get("next")

def write_raw_streaming_data(filename, my_data):
    with open(filename, mode="w+") as file:
        file.write(json.dumps(my_data))

def main() -> None:
    logging.info("START")
    # Building urls and fetching the data
    amazon_url = build_serpapi_json_url("amazon", "k=Coffee", "amazon_domain=amazon.com")
    google_url = build_serpapi_json_url("google_shopping", "location=None", "q=Coffee")

    amazon_raw_data = []
    google_raw_data = []
    
    for coffee_page in fetch_all_coffee_pages(amazon_url):
        logging.info("Got %s", coffee_page)
        amazon_raw_data.append(coffee_page)

    for loc in google_locations:
        google_url = build_serpapi_json_url("google_shopping", f"location={loc}", "q=Coffee")
        for coffee_page in fetch_all_coffee_pages(google_url):
                google_raw_data.append(coffee_page)     

    write_raw_streaming_data(google_data_file, google_raw_data)
    write_raw_streaming_data(amazon_data_file, amazon_raw_data)

if __name__ == "__main__":
    main()
    

#########################OLD CODE###############################