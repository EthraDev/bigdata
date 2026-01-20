import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

def generate_clients(n_clients: int, output_path: str) -> list[int]:
    countires = ['USA', 'Canada', 'UK', 'Germany', 'France', 'Australia']
    
    clients = []
    client_ids = []
    
    for i in range(1, n_clients + 1):
        date_inscription = fake.date_between(start_date='-2y', end_date='today')
        clients.append({
            'client_id': i,
            'name': fake.name(),
            'email': fake.email(),
            'date_inscription': date_inscription.strftime('%Y-%m-%d'),
            'country': random.choice(countires)
        })
        client_ids.append(i)
    
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, mode='w', newline='', encoding= "utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=['client_id', 'name', 'email', 'date_inscription', 'country'])
        writer.writeheader()
        writer.writerows(clients)
        
    print(f"Generated {n_clients} clients to {output_path}")
    return client_ids

if __name__ == "__main__":
    output_dir = Path(__file__).parent.parent / "data" / "sources"
    
    clients_ids = generate_clients(
        n_clients=1500,
        output_path=str(output_dir / "clients.csv")
    )
    
def generate_achats(client_ids: list[int], avg_purchases_per_client: int, output_path: str) -> None:
    """
    Generate fake purchase data
    
    Args:
        client_ids (list[int]): List of client IDs to generate purchases for.
        id_achat, id_client, date_achat, montant, produit
        avg_purchases_per_client (int): Average number of purchases per client.
        output_path (str): Path to save the generated CSV file.
    """
    
    products = ["Laptop", "Smartphone", "Tablet", "Headphones", "Smartwatch", "Camera", "Printer", "Monitor", "Keyboard", "Mouse"]

    # Price ranges (min, max) by product
    price_ranges = {
        "Laptop": (700, 2500),
        "Smartphone": (300, 1400),
        "Tablet": (150, 900),
        "Headphones": (20, 400),
        "Smartwatch": (100, 600),
        "Camera": (200, 1800),
        "Printer": (50, 600),
        "Monitor": (80, 800),
        "Keyboard": (10, 200),
        "Mouse": (5, 150)
    }

    purchases = []
    id_achat = 1

    for client_id in client_ids:
        # number of purchases per client: sample around the average with some variance
        n_purchases = max(0, int(random.gauss(avg_purchases_per_client, max(1, avg_purchases_per_client * 0.5))))

        for _ in range(n_purchases):
            produit = random.choice(products)
            pr_min, pr_max = price_ranges.get(produit, (5, 100))
            montant = round(random.uniform(pr_min, pr_max), 2)
            date_achat = fake.date_between(start_date='-2y', end_date='today').strftime('%Y-%m-%d')

            purchases.append({
                'id_achat': id_achat,
                'id_client': client_id,
                'date_achat': date_achat,
                'montant': montant,
                'produit': produit
            })
            id_achat += 1

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    with open(output_path, mode='w', newline='', encoding='utf-8') as file:
        writer = csv.DictWriter(file, fieldnames=['id_achat', 'id_client', 'date_achat', 'montant', 'produit'])
        writer.writeheader()
        writer.writerows(purchases)

    print(f"Generated {len(purchases)} purchases for {len(client_ids)} clients to {output_path}")
    
if __name__ == "__main__":
    output_dir = Path(__file__).parent.parent / "data" / "sources"
    
    # Assuming clients have already been generated
    clients_ids = list(range(1, 1501))  # IDs from 1 to 1500
    
    generate_achats(
        client_ids=clients_ids,
        avg_purchases_per_client=10,
        output_path=str(output_dir / "achats.csv")
    )