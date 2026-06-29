import sqlite3
import os
print(os.getcwd())            # where Python is actually looking
print(os.path.exists("products.db"))   # True only if it found one here
conn = sqlite3.connect("products.db")
cursor = conn.cursor()

conn.close()