from conn import get_db_connection

def create_tables():
    conn, config = get_db_connection()
    cursor = conn.cursor()

    # Extract table names from config
    customers_table = config['tables']['customers']['name']
    products_table = config['tables']['products']['name']
    sales_table = config['tables']['sales']['name']

    # Table creation queries
    create_customers = f"""
    CREATE TABLE IF NOT EXISTS {customers_table} (
        CustomerID INT PRIMARY KEY,
        FirstName VARCHAR(50),
        LastName VARCHAR(50),
        Email VARCHAR(100),
        City VARCHAR(50)
    );
    """

    create_products = f"""
    CREATE TABLE IF NOT EXISTS {products_table} (
        ProductID INT PRIMARY KEY,
        ProductName VARCHAR(100),
        Category VARCHAR(50),
        Price DECIMAL(10,2)
    );
    """

    create_sales = f"""
    CREATE TABLE IF NOT EXISTS {sales_table} (
        ProductID INT,
        CustomerID INT,
        SaleDate DATE,
        Quantity INT,
        TotalAmount DECIMAL(10,2),
        FOREIGN KEY (ProductID) REFERENCES {products_table}(ProductID),
        FOREIGN KEY (CustomerID) REFERENCES {customers_table}(CustomerID)
    );
    """

    # Execute queries
    cursor.execute(create_customers)
    cursor.execute(create_products)
    cursor.execute(create_sales)

    conn.commit()
    cursor.close()
    conn.close()
    print("Tables created successfully.")

if __name__ == "__main__":
    create_tables()
