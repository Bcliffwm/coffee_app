import requests
import json
import logging

# Default Global parameter for this script
serpapi_json_url_base = "https://serpapi.com/search.json?engine="
raw_data_file = "./data/streaming_coffee_data_raw.json"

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
        'google_product': {'url': f"{serpapi_json_url_base}{[params[0]]}&{params[1]}&{params[2]}",
                           'params': ['product_id', 'offer_view']},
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
    with open(filename, mode="w") as file:
        file.write(json.dumps(my_data))

# Writing the data locally first - TODO: get data ingested into the Postgres instance
def main() -> None:
    logging.info("START")
    url = build_serpapi_json_url("amazon", "k=Coffee", "amazon_domain=amazon.com")

    all_coffee_raw_data = []
    for coffee_page in fetch_all_coffee_pages(url):
        logging.info("Got %s", coffee_page)
        all_coffee_raw_data.append(coffee_page)


    write_raw_streaming_data(raw_data_file, all_coffee_raw_data)

if __name__ == "__main__":
    main()
    

#########################OLD CODE###############################
# request = requests.get('https://serpapi.com/search.json?engine=google_product&product_id=4172129135583325756&offer_view=true').json()

# request = requests.get(build_serpapi_json_url("amazon", "k=Coffee", "amazon_domain=amazon.com")).json()

# with open('data/raw_products.json', mode='w') as file:
#     file.write(json.dumps(request))

# url = build_serpapi_json_url("amazon", "k=Coffee", "amazon_domain=amazon.com")
    # if url == "Malformatted URL":
    #     print("Invalid SerpApi parameters provided.")
    #     return

    # try:
    #     raw_streaming_data = requests.get(url)
    #     write_raw_streaming_data("../data/streaming_coffee_data_raw.json", raw_streaming_data)
    #     print("Saved raw SerpApi data successfully.")
    # except Exception as e:
    #     print(f"Issue writing streaming data: {e}")