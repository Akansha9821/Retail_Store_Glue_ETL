from conn import get_db_connection
import pandas as pd
import os

def insert_data():
    conn, config = get_db_connection()
    cursor = conn.cursor()

    # Base path where your CSV files are stored
    base_path = os.path.join(os.path.dirname(__file__), "..", "Reatils_dataset")

    # --- Customers ---
    customers_file = os.path.join(base_path, "customers.csv")
    customers_df = pd.read_csv(customers_file)
    for _, row in customers_df.iterrows():
        cursor.execute("""
            INSERT INTO customers (CustomerID, FirstName, LastName, Email, City)
            VALUES (%s, %s, %s, %s, %s)
        """, (row['CustomerID'], row['FirstName'], row['LastName'], row['Email'], row['City']))

    # --- Products ---
    products_file = os.path.join(base_path, "products.csv")
    products_df = pd.read_csv(products_file)
    for _, row in products_df.iterrows():
        cursor.execute("""
            INSERT INTO products (ProductID, ProductName, Category, Price)
            VALUES (%s, %s, %s, %s)
        """, (row['ProductID'], row['ProductName'], row['Category'], row['Price']))

    # --- Sales ---
    sales_file = os.path.join(base_path, "sales.csv")
    sales_df = pd.read_csv(sales_file)
    for _, row in sales_df.iterrows():
        cursor.execute("""
            INSERT INTO sales (ProductID, CustomerID, SaleDate, Quantity, TotalAmount)
            VALUES (%s, %s, %s, %s, %s)
        """, (row['ProductID'], row['CustomerID'], row['SaleDate'], row['Quantity'], row['TotalAmount']))

    conn.commit()
    cursor.close()
    conn.close()
    print("Data inserted successfully from local CSV files.")

if __name__ == "__main__":
    insert_data()
