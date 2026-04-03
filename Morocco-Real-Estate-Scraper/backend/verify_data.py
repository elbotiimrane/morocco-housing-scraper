import sqlite3

def verify():
    conn = sqlite3.connect('listings.db')
    cursor = conn.cursor()
    
    # 1. Check for Sale listings < 10,000 MAD
    cursor.execute('SELECT COUNT(*) FROM listings WHERE "transaction"="Vente" AND price < 10000')
    sale_anomalies = cursor.fetchone()[0]
    
    # 2. Check for Rent listings < 200 MAD
    cursor.execute('SELECT COUNT(*) FROM listings WHERE "transaction"="Location" AND price < 200')
    rent_anomalies = cursor.fetchone()[0]
    
    # 3. Check for 0 price or 0 surface
    cursor.execute('SELECT COUNT(*) FROM listings WHERE price = 0')
    zero_prices = cursor.fetchone()[0]
    cursor.execute('SELECT COUNT(*) FROM listings WHERE surface = 0')
    zero_surfaces = cursor.fetchone()[0]

    # 4. Check source distribution
    cursor.execute('SELECT source, COUNT(*) FROM listings GROUP BY source')
    distribution = {row[0]: row[1] for row in cursor.fetchall()}
    
    print("--- VERIFICATION REPORT ---")
    print(f"Total Sale Anomalies (<10k): {sale_anomalies}")
    print(f"Total Rent Anomalies (<200): {rent_anomalies}")
    print(f"Total Zero Prices: {zero_prices}")
    print(f"Total Zero Surfaces: {zero_surfaces}")
    print("\nSource Counts:")
    for src in ["Avito.ma", "Mubawab.ma", "Sarouty.ma"]:
        print(f"  - {src}: {distribution.get(src, 0)}")

    if zero_prices > 0:
        print("\nZero Price Outliers:")
        cursor.execute('SELECT source, "transaction", url FROM listings WHERE price=0')
        for row in cursor.fetchall():
            print(f"  - Source: {row[0]}, Txn: {row[1]}, URL: {row[2]}")
        
    if sale_anomalies == 0 and rent_anomalies == 0 and zero_prices == 0:
        if distribution.get("Sarouty.ma", 0) > 0:
            print("\nSUCCESS: All sources collected clean data!")
        else:
            print("\nPENDING: Avito/Mubawab clean. Waiting for Sarouty.ma...")
    else:
        print("\nWARNING: Some anomalies detected or Sarouty.ma still empty.")

    conn.close()

if __name__ == "__main__":
    verify()
