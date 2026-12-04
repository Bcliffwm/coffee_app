import requests
import json

# Default Global parameter for this script
serpapi_json_url_base = "https://serpapi.com/search.json?engine="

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
def get_request(url: str):
    return requests.get(url).json()

def write_raw_streaming_data(filename, my_data):
    with open(filename, mode="w") as file:
        file.write(json.dumps(my_data))

# Writing the data locally first - TODO: get data ingested into the Postgres instance
def main() -> None:
    url = build_serpapi_json_url("amazon", "k=Coffee", "amazon_domain=amazon.com")
    if url == "Malformatted URL":
        print("Invalid SerpApi parameters provided.")
        return

    try:
        raw_streaming_data = get_request(url)
        write_raw_streaming_data("../data/streaming_coffee_data_raw.json", raw_streaming_data)
        print("Saved raw SerpApi data successfully.")
    except Exception as e:
        print(f"Issue writing streaming data: {e}")
    
if __name__ == "__main__":
    main()
    

#########################OLD CODE###############################
# request = requests.get('https://serpapi.com/search.json?engine=google_product&product_id=4172129135583325756&offer_view=true').json()

# request = requests.get(build_serpapi_json_url("amazon", "k=Coffee", "amazon_domain=amazon.com")).json()

# with open('data/raw_products.json', mode='w') as file:
#     file.write(json.dumps(request))