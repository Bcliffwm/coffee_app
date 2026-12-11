import re
from faker import Faker
from faker.providers import DynamicProvider
from datetime import datetime

ADDRESS_PATTERN = re.compile(
    r"^(?P<street>.+?)\n(?P<city>[^,\n]+?),?\s+(?P<state>[A-Z]{2})\s+(?P<zip>\d{5}(?:-\d{4})?)$",
    re.DOTALL,
)

CREDIT_CARD_PATTERN = re.compile(
    r"^(?P<card_name>.+?)\n(?P<cardholder_name>.+?)\n(?P<credit_card_number>[0-9]+(?=[ ]))[ ](?P<card_date>.+?)\n(?:CVC|CID|CVV|CSC):[ ](?P<security_number>[0-9]+(?=$|\n))",
    # re.DOTALL,
)

def unpack_address(user_address: dict):
    raw_address = user_address.get("address", "")
    match = ADDRESS_PATTERN.match(raw_address.strip())
    if not match:
        raise ValueError(f"Unexpected Faker address format: {raw_address!r}")
    return (
        match.group("street").replace("\n", ", "),
        match.group("city").strip(),
        match.group("state"),
        match.group("zip"),
    )

def unpack_credit_card_info(raw_info: str):

    match = CREDIT_CARD_PATTERN.match(raw_info.strip())
    if not match:
        raise ValueError(f"Unexpected Faker credit card format: {raw_info!r}")

    return (
        match.group("card_name"),
        match.group("cardholder_name"),
        match.group("credit_card_number"),
        match.group("card_date"),
        match.group("security_number")
    )

def generate_users(num_users: int = 100) -> dict:
    fake = Faker(['en_US'])
    
    tier_provider = DynamicProvider(
        provider_name="subscription_tier",
        elements = ["bronze", "silver", "gold"]
    )

    fake.add_provider(tier_provider)

    all_users = {}
    for i in range(1, num_users + 1):
        profile = fake.profile(fields=['name', 'username', 'address', 'mail','birthdate', 'job', 'ssn'])
        
        street_addr, city, state, zip_code = unpack_address(profile)

        credit_info = fake.credit_card_full()
        card_name, cardholder_name, credit_card_num, card_date, security_num = unpack_credit_card_info(credit_info)
        
        profile['subscription_tier'] = fake.subscription_tier()
        profile["membership_discount_rate"] = 0.0 if profile['subscription_tier'] == "bronze" else 0.15
        profile["street_address"] = street_addr
        profile["city"] = city
        profile["state_abbr"] = state
        profile["zip_code"] = zip_code
        profile["card_name"] = card_name
        profile["cardholder_name"] = cardholder_name
        profile["credit_card_num"] = int(credit_card_num)
        profile["expiration_date"] = datetime.strptime(f"{card_date}", "%m/%y").date()
        profile["security_number"] = int(security_num)

        profile.pop('address')

        all_users[i] = profile

    return all_users