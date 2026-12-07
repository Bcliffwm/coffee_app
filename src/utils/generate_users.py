import re
from faker import Faker
from faker.providers import DynamicProvider

ADDRESS_PATTERN = re.compile(
    r"^(?P<street>.+?)\n(?P<city>[^,\n]+?),?\s+(?P<state>[A-Z]{2})\s+(?P<zip>\d{5}(?:-\d{4})?)$",
    re.DOTALL,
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
        
        # profile.update(street_address=street_addr)
        # profile.update(city=city.replace("\n", ""))
        # profile.update(state_abbr=state)
        # profile.update(zip_code=zip_code)
        profile['subscription_tier'] = fake.subscription_tier()
        profile["street_address"] = street_addr
        profile["city"] = city
        profile["state_abbr"] = state
        profile["zip_code"] = zip_code
        profile.pop('address')

        all_users[i] = profile

    return all_users