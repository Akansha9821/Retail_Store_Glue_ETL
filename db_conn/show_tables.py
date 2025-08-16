from conn import get_db_connection

def show_tables():
    conn, config = get_db_connection()
    cursor = conn.cursor()

    # Show all tables
    cursor.execute("SHOW TABLES;")
    tables = cursor.fetchall()

    print("Tables in the database:")
    for table in tables:
        table_name = table[0]
        print(f"\n{table_name}")

        # Show schema for each table
        cursor.execute(f"DESCRIBE {table_name};")
        schema = cursor.fetchall()
        for col in schema:
            print(f"   {col[0]} - {col[1]}")

    cursor.close()
    conn.close()

if __name__ == "__main__":
    show_tables()
