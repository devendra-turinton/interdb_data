#!/usr/bin/env python3
"""
Comprehensive Manufacturing Synthetic Data Generator for Trivium Operations
Based on actual MRP Excel structure and aluminum can manufacturing processes
Creates IT data in PostgreSQL, OT data in MySQL, and Sensor data in MongoDB
Scale: $50B production factory with aluminum slug supply chain management
"""

import psycopg2
import mysql.connector
from pymongo import MongoClient
import random
import datetime
import uuid
import numpy as np
from faker import Faker
import pandas as pd
import json
from decimal import Decimal
import time
import threading
from concurrent.futures import ThreadPoolExecutor

# Initialize Faker for realistic data generation
fake = Faker()

# Configuration
POSTGRES_CONFIG = {
    'host': 'localhost',
    'database': 'trivium_it_data',
    'user': 'postgres',
    'password': 'harish9@HY',
    'port': 5432
}

MYSQL_CONFIG = {
    'host': 'localhost',
    'database': 'trivium_ot_data',
    'user': 'root',
    'password': 'harish9@HY',
    'port': 3306
}

MONGODB_CONFIG = {
    'host': 'localhost',
    'port': 27017,
    'database': 'trivium_sensor_data'
}

# Scale factors for $50B factory (based on actual Trivium MRP data)
SCALE_FACTORS = {
    'production_lines': 150,
    'suppliers': 500,
    'customers': 2000,
    'employees': 50000,
    'work_orders': 50000,  # Based on 983 active orders scaled up
    'inventory_locations': 2000,  # Based on 209 locations scaled up
    'equipment_units': 5000,
    'slug_types': 200,  # Based on actual slug variations
    'aluminum_alloys': ['1070', '3104', '5182', '5052', '6061', 'Advanced Alloy'],
    'daily_sensor_readings': 2000000
}

# Actual aluminum slug dimensions from Trivium data
SLUG_DIMENSIONS = [
    "34.7 X 4.2", "34.7 X 4.5", "34.7 X 4.9", "53.5 X 6.3", "55.6 X 5.6", 
    "59.5 X 5.4", "66.0 X 7.2", "70.0 X 8.1", "73.0 X 9.5", "52.3 X 5.8",
    "48.6 X 4.8", "42.1 X 3.9", "65.2 X 6.8", "58.4 X 5.2", "61.8 X 6.1"
]

# Actual suppliers from Trivium data
SUPPLIERS = [
    {"id": "5194", "name": "ALUMINIUM RHEINFELDEN SEMIS GMBH", "country": "Germany"},
    {"id": "5196", "name": "ALUCON PUBLIC CO., LTD.", "country": "Thailand"},
    {"id": "5198", "name": "BALL CORPORATION", "country": "USA"},
    {"id": "5200", "name": "NORSK HYDRO ASA", "country": "Norway"},
    {"id": "5202", "name": "NOVELIS INC.", "country": "Canada"}
]

class DatabaseManager:
    def __init__(self):
        self.pg_conn = None
        self.mysql_conn = None
        self.mongo_client = None
        self.mongo_db = None
        
    def connect_all(self):
        """Connect to all databases"""
        try:
            # PostgreSQL connection - first try to connect to the database
            try:
                self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
                print("Connected to PostgreSQL")
            except psycopg2.OperationalError:
                # If database doesn't exist, connect to postgres database
                postgres_config_temp = POSTGRES_CONFIG.copy()
                postgres_config_temp['database'] = 'postgres'
                self.pg_conn = psycopg2.connect(**postgres_config_temp)
                print("Connected to PostgreSQL (postgres database)")
            
            # MySQL connection - connect without database first
            try:
                self.mysql_conn = mysql.connector.connect(**MYSQL_CONFIG)
                print("Connected to MySQL")
            except mysql.connector.errors.ProgrammingError:
                # If database doesn't exist, connect without database
                mysql_config_no_db = MYSQL_CONFIG.copy()
                mysql_config_no_db.pop('database', None)
                self.mysql_conn = mysql.connector.connect(**mysql_config_no_db)
                print("Connected to MySQL (no database selected)")
            
            # MongoDB connection
            self.mongo_client = MongoClient(MONGODB_CONFIG['host'], MONGODB_CONFIG['port'])
            self.mongo_db = self.mongo_client[MONGODB_CONFIG['database']]
            print("Connected to MongoDB")
            
        except Exception as e:
            print(f"Database connection error: {e}")
            
    def close_all(self):
        """Close all database connections"""
        if self.pg_conn:
            self.pg_conn.close()
        if self.mysql_conn:
            self.mysql_conn.close()
        if self.mongo_client:
            self.mongo_client.close()

class PostgreSQLITData:
    """Handles IT (Enterprise) data in PostgreSQL - ERP, Supply Chain, Financial"""
    
    def __init__(self, db_manager):
        self.db_manager = db_manager
        self.conn = db_manager.pg_conn
        
    def create_database_and_tables(self):
        """Create PostgreSQL database and all IT tables"""
        
        # Create database first
        try:
            temp_conn = psycopg2.connect(
                host=POSTGRES_CONFIG['host'],
                database='postgres',
                user=POSTGRES_CONFIG['user'],
                password=POSTGRES_CONFIG['password'],
                port=POSTGRES_CONFIG['port']
            )
            temp_conn.autocommit = True
            cursor = temp_conn.cursor()
            
            # Terminate all connections to the target database
            cursor.execute(f"""
                SELECT pg_terminate_backend(pg_stat_activity.pid)
                FROM pg_stat_activity
                WHERE pg_stat_activity.datname = '{POSTGRES_CONFIG['database']}'
                AND pid <> pg_backend_pid()
            """)
            
            # Drop and recreate database
            cursor.execute(f"DROP DATABASE IF EXISTS {POSTGRES_CONFIG['database']}")
            cursor.execute(f"CREATE DATABASE {POSTGRES_CONFIG['database']}")
            cursor.close()
            temp_conn.close()
            print(f"Created PostgreSQL database: {POSTGRES_CONFIG['database']}")
        except Exception as e:
            print(f"Error creating PostgreSQL database: {e}")
        
        # Reconnect to the new database
        self.conn = psycopg2.connect(**POSTGRES_CONFIG)
        self.db_manager.pg_conn = self.conn
        cursor = self.conn.cursor()
        
        # Suppliers (matching Trivium's supplier structure)
        cursor.execute("""
            CREATE TABLE suppliers (
                supplier_id SERIAL PRIMARY KEY,
                supplier_code VARCHAR(20) UNIQUE NOT NULL,
                supplier_name VARCHAR(200) NOT NULL,
                country VARCHAR(100),
                address TEXT,
                city VARCHAR(100),
                phone VARCHAR(50),
                email VARCHAR(100),
                contact_person VARCHAR(150),
                payment_terms INTEGER DEFAULT 30,
                credit_rating VARCHAR(10),
                lead_time_days INTEGER DEFAULT 21,
                is_active BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Customers (matching Production Plan customer structure)
        cursor.execute("""
            CREATE TABLE customers (
                customer_id SERIAL PRIMARY KEY,
                customer_code VARCHAR(200) UNIQUE NOT NULL,
                customer_name VARCHAR(200) NOT NULL,
                customer_type VARCHAR(50) DEFAULT 'external',
                address TEXT,
                city VARCHAR(100),
                state VARCHAR(50),
                country VARCHAR(50),
                payment_terms INTEGER DEFAULT 30,
                credit_limit DECIMAL(15,2),
                is_active BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Aluminum Slugs (based on actual slug dimensions)
        cursor.execute("""
            CREATE TABLE aluminum_slugs (
                slug_id SERIAL PRIMARY KEY,
                slug_code VARCHAR(50) UNIQUE NOT NULL,
                slug_description VARCHAR(200),
                dimensions VARCHAR(50), -- e.g., "34.7 X 4.5"
                diameter DECIMAL(8,4),
                height DECIMAL(8,4),
                alloy_type VARCHAR(50), -- 1070, Advanced Alloy, etc.
                weight_kg DECIMAL(10,4),
                material_grade VARCHAR(50),
                supplier_id INTEGER,
                cost_per_kg DECIMAL(10,4),
                lead_time_days INTEGER,
                minimum_order_qty DECIMAL(12,2),
                is_active BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Slug Mapping (BOM to Supplier mapping like Trivium's Excel)
        cursor.execute("""
            CREATE TABLE slug_mapping (
                mapping_id SERIAL PRIMARY KEY,
                bom_slug_lookup VARCHAR(50) NOT NULL,
                supplier_slug VARCHAR(50) NOT NULL,
                supplier_id INTEGER NOT NULL,
                supplier_description TEXT,
                substitution_priority INTEGER DEFAULT 1,
                cost_variance_percent DECIMAL(5,2) DEFAULT 0,
                quality_rating VARCHAR(20) DEFAULT 'approved',
                notes TEXT,
                effective_date DATE DEFAULT CURRENT_DATE,
                end_date DATE,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # Inventory Locations (matching OH Qty Detail structure)
        cursor.execute("""
            CREATE TABLE inventory_locations (
                location_id SERIAL PRIMARY KEY,
                location_code VARCHAR(20) UNIQUE NOT NULL,
                location_name VARCHAR(100),
                facility VARCHAR(50),
                zone VARCHAR(20),
                aisle VARCHAR(10),
                shelf VARCHAR(10),
                bin VARCHAR(10),
                location_type VARCHAR(50), -- warehouse, staging, production
                capacity_mt DECIMAL(12,2),
                temperature_controlled BOOLEAN DEFAULT FALSE,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # On-Hand Inventory (matching OH Qty Detail from Excel)
        cursor.execute("""
            CREATE TABLE inventory_on_hand (
                inventory_id SERIAL PRIMARY KEY,
                location_id INTEGER NOT NULL,
                slug_id INTEGER NOT NULL,
                vendor_id INTEGER,
                inventory_date DATE NOT NULL,
                skids INTEGER DEFAULT 0,
                boxes INTEGER DEFAULT 0,
                kgs_on_full_skid DECIMAL(10,2),
                boxes_on_full_skid INTEGER,
                kgs_per_box DECIMAL(8,2),
                total_weight_kg DECIMAL(12,2),
                total_slugs INTEGER,
                container_number VARCHAR(50),
                lot_number VARCHAR(50),
                slugs_per_kg DECIMAL(8,4),
                status VARCHAR(20) DEFAULT 'available',
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Purchase Orders (enhanced for aluminum slug procurement)
        cursor.execute("""
            CREATE TABLE purchase_orders (
                po_id SERIAL PRIMARY KEY,
                po_number VARCHAR(30) UNIQUE NOT NULL,
                supplier_id INTEGER NOT NULL,
                po_date DATE NOT NULL,
                required_date DATE,
                delivery_date DATE,
                port VARCHAR(100),
                transport_mode VARCHAR(20), -- Rail, Truck, Ship
                production_month VARCHAR(20),
                expected_arrival_month VARCHAR(20),
                ship_name VARCHAR(100),
                status VARCHAR(20) DEFAULT 'open',
                subtotal DECIMAL(15,2),
                tax_amount DECIMAL(15,2),
                total_amount DECIMAL(15,2),
                currency VARCHAR(10) DEFAULT 'USD',
                buyer_id INTEGER,
                approved_by INTEGER,
                approved_date TIMESTAMP,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Purchase Order Lines (for slug procurement)
        cursor.execute("""
            CREATE TABLE purchase_order_lines (
                po_line_id SERIAL PRIMARY KEY,
                po_id INTEGER NOT NULL,
                line_number INTEGER,
                slug_id INTEGER NOT NULL,
                quantity_mt DECIMAL(12,4), -- Metric Tons
                quantity_slugs INTEGER,
                unit_price_per_kg DECIMAL(10,4),
                line_total DECIMAL(15,2),
                required_date DATE,
                promised_date DATE,
                container_number VARCHAR(50),
                status VARCHAR(20) DEFAULT 'open',
                notes TEXT
            )
        """)
        
        # Delivery Tracking (matching Delivery Detail from Excel)
        cursor.execute("""
            CREATE TABLE delivery_tracking (
                delivery_id SERIAL PRIMARY KEY,
                po_id INTEGER NOT NULL,
                supplier_id INTEGER NOT NULL,
                container_number VARCHAR(50),
                ship_name VARCHAR(100),
                port VARCHAR(100),
                transport_mode VARCHAR(20),
                etd DATE, -- Estimated Time of Departure
                eta DATE, -- Estimated Time of Arrival
                actual_arrival_date DATE,
                production_month VARCHAR(20),
                expected_arrival_month VARCHAR(20),
                quantity_mt DECIMAL(12,4),
                quantity_slugs INTEGER,
                slug_id INTEGER,
                status VARCHAR(30) DEFAULT 'in_transit',
                tracking_notes TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Products (finished aluminum cans)
        cursor.execute("""
            CREATE TABLE products (
                product_id SERIAL PRIMARY KEY,
                product_code VARCHAR(50) UNIQUE NOT NULL,
                product_description TEXT,
                can_size VARCHAR(20), -- 250ml, 330ml, 500ml, etc.
                can_diameter DECIMAL(8,2),
                can_height DECIMAL(8,2),
                bottom_thickness DECIMAL(8,4),
                wall_thickness DECIMAL(8,4),
                lacquer_type VARCHAR(50),
                primary_slug_id INTEGER,
                standard_cost DECIMAL(10,4),
                list_price DECIMAL(10,2),
                category VARCHAR(100),
                is_active BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Bill of Materials (BOM for can production)
        cursor.execute("""
            CREATE TABLE bill_of_materials (
                bom_id SERIAL PRIMARY KEY,
                product_id INTEGER NOT NULL,
                slug_id INTEGER NOT NULL,
                quantity_per_unit DECIMAL(12,6), -- slugs per can
                weight_per_unit_kg DECIMAL(10,6),
                scrap_factor DECIMAL(5,4) DEFAULT 0.03,
                operation_sequence INTEGER,
                alternative_rank INTEGER DEFAULT 1,
                effective_date DATE DEFAULT CURRENT_DATE,
                end_date DATE,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # Work Orders (matching Production Plan structure)
        cursor.execute("""
            CREATE TABLE work_orders (
                work_order_id SERIAL PRIMARY KEY,
                work_order_number VARCHAR(30) UNIQUE NOT NULL,
                customer_id INTEGER,
                product_id INTEGER NOT NULL,
                scheduled_date TIMESTAMP,
                requested_date DATE,
                order_date DATE,
                completed_date DATE,
                quantity_planned INTEGER,
                quantity_produced INTEGER DEFAULT 0,
                priority VARCHAR(20) DEFAULT 'normal',
                status VARCHAR(30) DEFAULT 'planned',
                slug_type VARCHAR(50),
                brush VARCHAR(100),
                pr VARCHAR(100), -- Process Route
                shoulder VARCHAR(100),
                mtr VARCHAR(100), -- Material Tracking Reference
                notes TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Demand Planning (matching Demand sheet structure)
        cursor.execute("""
            CREATE TABLE demand_forecast (
                forecast_id SERIAL PRIMARY KEY,
                slug_id INTEGER NOT NULL,
                alloy_type VARCHAR(50),
                forecast_month DATE,
                forecasted_quantity_kg DECIMAL(12,4),
                forecasted_quantity_slugs INTEGER,
                actual_quantity_kg DECIMAL(12,4) DEFAULT 0,
                actual_quantity_slugs INTEGER DEFAULT 0,
                forecast_accuracy DECIMAL(5,2),
                forecast_method VARCHAR(50) DEFAULT 'statistical',
                total_demand_kg DECIMAL(15,4),
                average_monthly_demand_kg DECIMAL(12,4),
                created_by INTEGER,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Safety Stock Calculations (matching Safety Stock Calcs)
        cursor.execute("""
            CREATE TABLE safety_stock_calculations (
                safety_stock_id SERIAL PRIMARY KEY,
                unique_id VARCHAR(100) UNIQUE NOT NULL,
                slug_dimensions VARCHAR(50),
                alloy_type VARCHAR(50),
                january_adj DECIMAL(15,4),
                february_adj DECIMAL(15,4),
                march_adj DECIMAL(15,4),
                april_adj DECIMAL(15,4),
                may_adj DECIMAL(15,4),
                june_adj DECIMAL(15,4),
                july_adj DECIMAL(15,4),
                august_adj DECIMAL(15,4),
                september_adj DECIMAL(15,4),
                october_adj DECIMAL(15,4),
                november_adj DECIMAL(15,4),
                december_adj DECIMAL(15,4),
                average_safety_stock DECIMAL(15,4),
                service_level DECIMAL(5,2) DEFAULT 95.0,
                lead_time_days INTEGER DEFAULT 21,
                demand_variability DECIMAL(8,4),
                last_calculated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Employees
        cursor.execute("""
            CREATE TABLE employees (
                employee_id SERIAL PRIMARY KEY,
                employee_number VARCHAR(20) UNIQUE NOT NULL,
                first_name VARCHAR(100),
                last_name VARCHAR(100),
                email VARCHAR(150),
                department VARCHAR(100),
                job_title VARCHAR(150),
                manager_id INTEGER,
                hire_date DATE,
                salary DECIMAL(12,2),
                shift VARCHAR(20),
                skill_level VARCHAR(20),
                location VARCHAR(100),
                status VARCHAR(20) DEFAULT 'active',
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Financial - Chart of Accounts
        cursor.execute("""
            CREATE TABLE chart_of_accounts (
                account_id SERIAL PRIMARY KEY,
                account_code VARCHAR(20) UNIQUE NOT NULL,
                account_name VARCHAR(200),
                account_type VARCHAR(50), -- asset, liability, equity, revenue, expense
                parent_account_id INTEGER,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # Financial - General Ledger
        cursor.execute("""
            CREATE TABLE general_ledger (
                gl_id SERIAL PRIMARY KEY,
                transaction_id VARCHAR(50),
                account_id INTEGER NOT NULL,
                transaction_date DATE,
                description TEXT,
                debit_amount DECIMAL(15,2),
                credit_amount DECIMAL(15,2),
                reference_number VARCHAR(50),
                department VARCHAR(100),
                work_order_id INTEGER,
                supplier_id INTEGER,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        self.conn.commit()
        cursor.close()
        print("Created all PostgreSQL IT tables")
    
    def populate_it_data(self):
        """Populate IT data with realistic aluminum manufacturing data"""
        cursor = self.conn.cursor()
        
        print("Populating IT data...")
        
        # 1. Populate Suppliers (based on actual Trivium suppliers)
        print("Inserting suppliers...")
        suppliers_data = []
        
        # Add actual Trivium suppliers first
        for supplier in SUPPLIERS:
            suppliers_data.append((
                supplier["id"],
                supplier["name"], 
                supplier["country"],
                fake.address(),
                fake.city(),
                fake.phone_number(),
                fake.email(),
                fake.name(),
                random.randint(15, 60),
                random.choice(['AAA', 'AA', 'A', 'BBB', 'BB']),
                random.randint(14, 45),
                True
            ))
        
        # Add more suppliers to reach scale
        for i in range(len(SUPPLIERS), SCALE_FACTORS['suppliers']):
            suppliers_data.append((
                str(5300 + i),
                fake.company() + " " + random.choice(["Ltd", "Inc", "Corp", "GmbH", "SA"]),
                fake.country(),
                fake.address(),
                fake.city(),
                fake.phone_number(),
                fake.email(),
                fake.name(),
                random.randint(15, 90),
                random.choice(['AAA', 'AA', 'A', 'BBB', 'BB', 'B']),
                random.randint(7, 45),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO suppliers (supplier_code, supplier_name, country, address, city, phone, email, contact_person, payment_terms, credit_rating, lead_time_days, is_active)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, suppliers_data)
        
        # 2. Populate Customers (based on Production Plan customers)
        print("Inserting customers...")
        customers_data = []
        
        # Add typical customer names from the data
        customer_types = [
            "PLZ CORP-MISSISSAUGA", "PLZ CORP-COAL CITY", "CONAGRA BRANDS",
            "PEPSI BOTTLING", "COCA COLA COMPANY", "NESTLE USA", "UNILEVER",
            "P&G MANUFACTURING", "LOREAL USA", "COLGATE PALMOLIVE"
        ]
        
        for i in range(SCALE_FACTORS['customers']):
            if i < len(customer_types):
                customer_name = customer_types[i]
            else:
                customer_name = fake.company() + " " + random.choice(["-NORTH", "-SOUTH", "-EAST", "-WEST", ""])
            
            customers_data.append((
                f"CUST{i+1:06d}",
                customer_name[:200],  # customer_name - max 200
                random.choice(['external', 'internal', 'subsidiary'])[:50],  # customer_type - max 50
                fake.address()[:255],  # address - TEXT field, but truncate for safety
                fake.city()[:100],  # city - max 100
                fake.state()[:50],  # state - max 50 (THIS IS THE ISSUE)
                fake.country()[:50],  # country - max 50
                random.randint(15, 90),
                random.randint(50000, 5000000),
                True
            ))
        
        # Insert in batches
        batch_size = 1000
        for i in range(0, len(customers_data), batch_size):
            batch = customers_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO customers (customer_code, customer_name, customer_type, address, city, state, country, payment_terms, credit_limit, is_active)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 3. Populate Aluminum Slugs (based on actual dimensions)
        print("Inserting aluminum slugs...")
        slugs_data = []
        
        for i, dimensions in enumerate(SLUG_DIMENSIONS * 15):  # Repeat to get more variety
            # Parse dimensions
            dim_parts = dimensions.split(' X ')
            diameter = float(dim_parts[0])
            height = float(dim_parts[1])
            
            # Calculate weight (aluminum density ~2.7 g/cm³)
            volume_cm3 = 3.14159 * (diameter/20)**2 * height  # rough calculation
            weight_kg = volume_cm3 * 2.7 / 1000
            
            alloy = random.choice(SCALE_FACTORS['aluminum_alloys'])
            supplier_id = random.randint(1, len(SUPPLIERS))
            
            slugs_data.append((
                f"SLUG-{dimensions.replace(' X ', 'x')}-{alloy}-{i+1:03d}",
                f"Aluminum Slug {dimensions} {alloy}",
                dimensions,
                diameter,
                height,
                alloy,
                round(weight_kg, 4),
                random.choice(['Food Grade', 'Industrial', 'Premium']),
                supplier_id,
                round(random.uniform(2.80, 4.50), 4),
                random.randint(14, 35),
                random.randint(500, 25000),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO aluminum_slugs (slug_code, slug_description, dimensions, diameter, height, alloy_type, weight_kg, material_grade, supplier_id, cost_per_kg, lead_time_days, minimum_order_qty, is_active)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, slugs_data)
        
        # 4. Populate Slug Mapping (BOM to Supplier mapping)
        print("Inserting slug mapping...")
        mapping_data = []
        
        # Create mappings for each slug dimension to multiple suppliers
        for dimensions in SLUG_DIMENSIONS:
            suppliers_for_slug = random.sample(range(1, min(len(SUPPLIERS)+1, 6)), k=random.randint(2, 4))
            
            for priority, supplier_id in enumerate(suppliers_for_slug, 1):
                mapping_data.append((
                    dimensions,
                    dimensions,  # Same dimension for supplier slug
                    supplier_id,
                    f"{dimensions} FLAT ALUM. SLUG - {SUPPLIERS[supplier_id-1]['name'] if supplier_id <= len(SUPPLIERS) else 'SUPPLIER'}",
                    priority,
                    random.uniform(-5.0, 5.0),  # Cost variance
                    random.choice(['approved', 'pending', 'preferred']),
                    None,
                    fake.date_between(start_date='-2y', end_date='today'),
                    None,
                    True
                ))
        
        cursor.executemany("""
            INSERT INTO slug_mapping (bom_slug_lookup, supplier_slug, supplier_id, supplier_description, substitution_priority, cost_variance_percent, quality_rating, notes, effective_date, end_date, is_active)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, mapping_data)
        
        # 5. Populate Inventory Locations
        print("Inserting inventory locations...")
        locations_data = []
        
        facilities = ['Facility_1', 'Facility_2', 'Facility_3', 'Facility_4', 'Facility_5']
        zones = ['A', 'B', 'C', 'D', 'E', 'F']
        
        for i in range(SCALE_FACTORS['inventory_locations']):
            facility = random.choice(facilities)
            zone = random.choice(zones)
            
            locations_data.append((
                f"{zone}{i+1:02d}-{random.randint(1,9)}{chr(65+random.randint(0,9))}",
                f"Location {zone}{i+1:02d}",
                facility,
                zone,
                f"A{random.randint(1,50):02d}",
                f"S{random.randint(1,20):02d}",
                f"B{random.randint(1,100):03d}",
                random.choice(['warehouse', 'staging', 'production', 'shipping']),
                round(random.uniform(10, 500), 2),
                random.choice([True, False]),
                True
            ))
        
        # Insert in batches
        for i in range(0, len(locations_data), batch_size):
            batch = locations_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO inventory_locations (location_code, location_name, facility, zone, aisle, shelf, bin, location_type, capacity_mt, temperature_controlled, is_active)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 6. Populate Products before Work Orders
        print("Inserting products...")
        products_data = []
        for i in range(500):
            products_data.append((
                f"PROD{i+1:06d}",
                f"Aluminum Can Product {i+1}",
                random.choice(['250ml', '330ml', '500ml', '750ml', '1000ml']),
                round(random.uniform(50, 70), 2),
                round(random.uniform(100, 150), 2),
                round(random.uniform(0.100, 0.150), 4),
                round(random.uniform(0.080, 0.120), 4),
                random.choice(['Interior', 'Exterior', 'Both', 'None']),
                random.randint(1, 50),  # primary_slug_id
                round(random.uniform(0.05, 0.15), 4),
                round(random.uniform(0.10, 0.30), 2),
                random.choice(['Standard', 'Premium', 'Economy']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO products (product_code, product_description, can_size, can_diameter, can_height, bottom_thickness, wall_thickness, lacquer_type, primary_slug_id, standard_cost, list_price, category, is_active)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, products_data)
        
        # 7. Populate Work Orders (based on Production Plan structure)
        print("Inserting work orders...")
        work_orders_data = []
        
        customers = list(range(1, min(SCALE_FACTORS['customers'], 100) + 1))
        products = list(range(1, 501))  # We created 500 products
        
        for i in range(SCALE_FACTORS['work_orders']):
            scheduled_date = fake.date_time_between(start_date='-90d', end_date='+30d')
            requested_date = scheduled_date + datetime.timedelta(days=random.randint(1, 30))
            order_date = scheduled_date - datetime.timedelta(days=random.randint(1, 60))
            
            status = random.choice(['planned', 'in_progress', 'completed', 'on_hold'])
            completed_date = scheduled_date + datetime.timedelta(hours=random.randint(2, 48)) if status == 'completed' else None
            
            work_orders_data.append((
                f"{80000 + i:06d}-{random.randint(1,3)}",
                random.choice(customers),
                random.choice(products),
                scheduled_date,
                requested_date.date(),
                order_date.date(),
                completed_date.date() if completed_date else None,
                random.randint(1000, 100000),
                random.randint(0, 95000) if status == 'completed' else random.randint(0, 50000),
                random.choice(['high', 'normal', 'low']),
                status,
                random.choice(SLUG_DIMENSIONS),
                random.choice(['Standard', 'Premium', 'Economy', 'Custom']),
                f"PR{random.randint(100,999)}",
                random.choice(['Standard', 'Wide', 'Narrow', 'Deep']),
                f"MTR{random.randint(10000,99999)}"
            ))
        
        # Insert in batches
        for i in range(0, len(work_orders_data), batch_size):
            batch = work_orders_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO work_orders (work_order_number, customer_id, product_id, scheduled_date, requested_date, order_date, completed_date, quantity_planned, quantity_produced, priority, status, slug_type, brush, pr, shoulder, mtr)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 8. Populate Inventory On-Hand
        print("Inserting inventory on-hand...")
        inventory_data = []
        
        # Get some location and slug IDs
        cursor.execute("SELECT location_id FROM inventory_locations LIMIT 500")
        location_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT slug_id, supplier_id FROM aluminum_slugs LIMIT 100")
        slug_supplier_data = cursor.fetchall()
        
        for _ in range(5000):  # Create 5000 inventory records
            location_id = random.choice(location_ids)
            slug_id, supplier_id = random.choice(slug_supplier_data)
            
            skids = random.randint(1, 20)
            boxes_per_skid = random.randint(10, 50)
            kgs_per_box = round(random.uniform(50, 200), 2)
            
            inventory_data.append((
                location_id,
                slug_id,
                supplier_id,
                fake.date_between(start_date='-30d', end_date='today'),
                skids,
                skids * boxes_per_skid,
                kgs_per_box * boxes_per_skid,
                boxes_per_skid,
                kgs_per_box,
                skids * boxes_per_skid * kgs_per_box,
                int(skids * boxes_per_skid * kgs_per_box / 0.15),  # approx slugs
                f"CONT{random.randint(1000, 9999)}",
                f"LOT{fake.date_this_year().strftime('%Y%m%d')}{random.randint(100, 999)}",
                round(1 / 0.15, 4),  # slugs per kg
                random.choice(['available', 'reserved', 'quality_hold'])
            ))
        
        # Insert in batches
        for i in range(0, len(inventory_data), batch_size):
            batch = inventory_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO inventory_on_hand (location_id, slug_id, vendor_id, inventory_date, skids, boxes, kgs_on_full_skid, boxes_on_full_skid, kgs_per_box, total_weight_kg, total_slugs, container_number, lot_number, slugs_per_kg, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 9. Populate Purchase Orders
        print("Inserting purchase orders...")
        po_data = []
        po_line_data = []
        
        cursor.execute("SELECT supplier_id FROM suppliers")
        all_supplier_ids = [row[0] for row in cursor.fetchall()]
        
        for i in range(2000):  # Create 2000 POs
            supplier_id = random.choice(all_supplier_ids)
            po_date = fake.date_between(start_date='-180d', end_date='today')
            po_id = i + 1
            
            subtotal = round(random.uniform(50000, 500000), 2)
            tax = round(subtotal * 0.08, 2)
            
            po_data.append((
                f"PO{datetime.datetime.now().year}{i+1:06d}",
                supplier_id,
                po_date,
                po_date + datetime.timedelta(days=random.randint(7, 45)),
                po_date + datetime.timedelta(days=random.randint(14, 60)),
                random.choice(['Shanghai', 'Hamburg', 'Los Angeles', 'Singapore']),
                random.choice(['Ship', 'Rail', 'Truck']),
                fake.date_between(start_date='-3M', end_date='+3M').strftime('%B %Y'),
                fake.date_between(start_date='-1M', end_date='+5M').strftime('%B %Y'),
                random.choice(['MSC ', 'Maersk ', 'COSCO ', 'Evergreen ']) + fake.word().upper(),
                random.choice(['open', 'in_transit', 'delivered', 'closed']),
                subtotal,
                tax,
                subtotal + tax,
                'USD',
                random.randint(1, 100),
                random.randint(1, 50),
                fake.date_time_between(start_date=po_date, end_date='now')
            ))
            
            # Create 2-5 line items per PO
            num_lines = random.randint(2, 5)
            for line_num in range(num_lines):
                slug_id = random.randint(1, 100)
                quantity_mt = round(random.uniform(10, 100), 4)
                unit_price = round(random.uniform(2.8, 4.5), 4)
                
                po_line_data.append((
                    po_id,
                    line_num + 1,
                    slug_id,
                    quantity_mt,
                    int(quantity_mt * 1000 / 0.15),  # approx slugs
                    unit_price,
                    round(quantity_mt * 1000 * unit_price, 2),
                    po_date + datetime.timedelta(days=random.randint(14, 60)),
                    po_date + datetime.timedelta(days=random.randint(21, 75)),
                    f"CONT{random.randint(1000, 9999)}",
                    random.choice(['open', 'shipped', 'received'])
                ))
        
        cursor.executemany("""
            INSERT INTO purchase_orders (po_number, supplier_id, po_date, required_date, delivery_date, port, transport_mode, production_month, expected_arrival_month, ship_name, status, subtotal, tax_amount, total_amount, currency, buyer_id, approved_by, approved_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, po_data)
        
        cursor.executemany("""
            INSERT INTO purchase_order_lines (po_id, line_number, slug_id, quantity_mt, quantity_slugs, unit_price_per_kg, line_total, required_date, promised_date, container_number, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, po_line_data)
        
        # 10. Populate Delivery Tracking
        print("Inserting delivery tracking...")
        delivery_data = []
        
        for i in range(1000):  # Create 1000 deliveries
            po_id = random.randint(1, 2000)
            supplier_id = random.choice(all_supplier_ids)
            
            etd = fake.date_between(start_date='-60d', end_date='+30d')
            eta = etd + datetime.timedelta(days=random.randint(14, 45))
            
            delivery_data.append((
                po_id,
                supplier_id,
                f"CONT{random.randint(10000, 99999)}",
                random.choice(['MSC GENEVA', 'MAERSK LIMA', 'COSCO SHIPPING', 'EVERGREEN ACE']),
                random.choice(['Shanghai', 'Hamburg', 'Los Angeles', 'Singapore']),
                random.choice(['Ship', 'Rail']),
                etd,
                eta,
                eta + datetime.timedelta(days=random.randint(-2, 5)) if random.random() > 0.3 else None,
                etd.strftime('%B %Y'),
                eta.strftime('%B %Y'),
                round(random.uniform(20, 200), 4),
                random.randint(50000, 500000),
                random.randint(1, 100),
                random.choice(['in_transit', 'arrived', 'customs_clearance', 'delivered']),
                None
            ))
        
        cursor.executemany("""
            INSERT INTO delivery_tracking (po_id, supplier_id, container_number, ship_name, port, transport_mode, etd, eta, actual_arrival_date, production_month, expected_arrival_month, quantity_mt, quantity_slugs, slug_id, status, tracking_notes)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, delivery_data)
        
        # 11. Populate Bill of Materials
        print("Inserting bill of materials...")
        bom_data = []
        
        cursor.execute("SELECT product_id FROM products")
        product_ids = [row[0] for row in cursor.fetchall()]
        
        for product_id in product_ids[:200]:  # First 200 products
            # Each product uses 1-3 different slugs
            num_slugs = random.randint(1, 3)
            for seq in range(num_slugs):
                bom_data.append((
                    product_id,
                    random.randint(1, 100),  # slug_id
                    round(random.uniform(0.1, 0.3), 6),  # slugs per can
                    round(random.uniform(0.015, 0.045), 6),  # weight per unit
                    round(random.uniform(0.02, 0.05), 4),  # scrap factor
                    seq + 1,
                    1 if seq == 0 else random.randint(2, 3),
                    fake.date_between(start_date='-2y', end_date='today'),
                    None,
                    True
                ))
        
        cursor.executemany("""
            INSERT INTO bill_of_materials (product_id, slug_id, quantity_per_unit, weight_per_unit_kg, scrap_factor, operation_sequence, alternative_rank, effective_date, end_date, is_active)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, bom_data)
        
        # 12. Populate Demand Forecast
        print("Inserting demand forecast...")
        forecast_data = []
        
        for month in range(12):  # 12 months of forecasts
            forecast_date = datetime.date.today().replace(day=1) + datetime.timedelta(days=30*month)
            
            for slug_id in range(1, 51):  # First 50 slugs
                forecasted_kg = round(random.uniform(10000, 100000), 4)
                actual_kg = forecasted_kg * random.uniform(0.8, 1.2) if month < 6 else 0
                
                forecast_data.append((
                    slug_id,
                    random.choice(SCALE_FACTORS['aluminum_alloys']),
                    forecast_date,
                    forecasted_kg,
                    int(forecasted_kg / 0.15),
                    round(actual_kg, 4),
                    int(actual_kg / 0.15),
                    round((1 - abs(actual_kg - forecasted_kg) / forecasted_kg) * 100, 2) if actual_kg > 0 else None,
                    'statistical',
                    forecasted_kg * 12,
                    forecasted_kg,
                    random.randint(1, 50)
                ))
        
        cursor.executemany("""
            INSERT INTO demand_forecast (slug_id, alloy_type, forecast_month, forecasted_quantity_kg, forecasted_quantity_slugs, actual_quantity_kg, actual_quantity_slugs, forecast_accuracy, forecast_method, total_demand_kg, average_monthly_demand_kg, created_by)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, forecast_data)
        
        # 13. Populate Safety Stock Calculations
        print("Inserting safety stock calculations...")
        safety_stock_data = []
        
        for dimensions in SLUG_DIMENSIONS:
            for alloy in SCALE_FACTORS['aluminum_alloys'][:3]:
                monthly_values = [round(random.uniform(5000, 25000), 4) for _ in range(12)]
                
                safety_stock_data.append((
                    f"{dimensions}_{alloy}",
                    dimensions,
                    alloy,
                    *monthly_values,  # Unpacks all 12 monthly values
                    round(sum(monthly_values) / 12, 4),
                    95.0,
                    21,
                    round(random.uniform(0.1, 0.3), 4)
                ))
        
        cursor.executemany("""
            INSERT INTO safety_stock_calculations (unique_id, slug_dimensions, alloy_type, january_adj, february_adj, march_adj, april_adj, may_adj, june_adj, july_adj, august_adj, september_adj, october_adj, november_adj, december_adj, average_safety_stock, service_level, lead_time_days, demand_variability)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, safety_stock_data)
        
        # 14. Populate Employees
        print("Inserting employees...")
        employees_data = []
        departments = ['Production', 'Quality', 'Maintenance', 'Logistics', 'Finance', 'HR', 'IT', 'Sales']
        
        for i in range(5000):  # Insert 5000 employees (subset of 50k for performance)
            employees_data.append((
                f"EMP{i+1:06d}",
                fake.first_name(),
                fake.last_name(),
                fake.email(),
                random.choice(departments),
                fake.job(),
                random.randint(1, 100) if i > 100 else None,
                fake.date_between(start_date='-10y', end_date='today'),
                round(random.uniform(40000, 150000), 2),
                random.choice(['Day', 'Night', 'Swing']),
                random.choice(['Junior', 'Mid', 'Senior', 'Expert']),
                f"Facility_{random.randint(1, 5)}",
                'active'
            ))
        
        # Insert in batches
        for i in range(0, len(employees_data), batch_size):
            batch = employees_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO employees (employee_number, first_name, last_name, email, department, job_title, manager_id, hire_date, salary, shift, skill_level, location, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 15. Populate Chart of Accounts
        print("Inserting chart of accounts...")
        accounts_data = [
            ('1000', 'Cash and Cash Equivalents', 'asset', None),
            ('1100', 'Accounts Receivable', 'asset', None),
            ('1200', 'Inventory', 'asset', None),
            ('1210', 'Raw Materials - Aluminum Slugs', 'asset', 3),
            ('1220', 'Work in Process', 'asset', 3),
            ('1230', 'Finished Goods', 'asset', 3),
            ('1500', 'Property, Plant & Equipment', 'asset', None),
            ('2000', 'Accounts Payable', 'liability', None),
            ('2100', 'Accrued Expenses', 'liability', None),
            ('3000', 'Common Stock', 'equity', None),
            ('3100', 'Retained Earnings', 'equity', None),
            ('4000', 'Sales Revenue', 'revenue', None),
            ('5000', 'Cost of Goods Sold', 'expense', None),
            ('5100', 'Raw Material Costs', 'expense', 13),
            ('5200', 'Direct Labor', 'expense', 13),
            ('5300', 'Manufacturing Overhead', 'expense', 13),
            ('6000', 'Operating Expenses', 'expense', None),
            ('6100', 'Salaries and Wages', 'expense', 17),
            ('6200', 'Utilities', 'expense', 17),
            ('6300', 'Maintenance and Repairs', 'expense', 17)
        ]
        
        cursor.executemany("""
            INSERT INTO chart_of_accounts (account_code, account_name, account_type, parent_account_id, is_active)
            VALUES (%s, %s, %s, %s, TRUE)
        """, accounts_data)
        
        # 16. Populate General Ledger
        print("Inserting general ledger entries...")
        gl_data = []
        
        cursor.execute("SELECT account_id, account_type FROM chart_of_accounts")
        accounts = cursor.fetchall()
        
        for _ in range(10000):  # Create 10000 GL entries
            account_id, account_type = random.choice(accounts)
            trans_date = fake.date_between(start_date='-180d', end_date='today')
            amount = round(random.uniform(1000, 100000), 2)
            
            # Determine debit/credit based on account type
            if account_type in ['asset', 'expense']:
                debit = amount
                credit = 0
            else:
                debit = 0
                credit = amount
            
            gl_data.append((
                f"TXN{fake.date_this_year().strftime('%Y%m%d')}{random.randint(1000, 9999)}",
                account_id,
                trans_date,
                fake.sentence(nb_words=6),
                debit,
                credit,
                f"REF{random.randint(10000, 99999)}",
                random.choice(departments),
                random.randint(1, 1000) if random.random() > 0.5 else None,
                random.randint(1, 500) if random.random() > 0.5 else None
            ))
        
        # Insert in batches
        for i in range(0, len(gl_data), batch_size):
            batch = gl_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO general_ledger (transaction_id, account_id, transaction_date, description, debit_amount, credit_amount, reference_number, department, work_order_id, supplier_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

        self.conn.commit()
        cursor.close()
        print("Completed IT data population")

class MySQLOTData:
    """Handles OT (Operational Technology) data in MySQL"""
    
    def __init__(self, db_manager):
        self.db_manager = db_manager
        self.conn = db_manager.mysql_conn
    
    def create_database_and_tables(self):
        """Create MySQL database and all OT tables for aluminum can manufacturing"""
        
        # Create database
        cursor = self.conn.cursor()
        cursor.execute(f"DROP DATABASE IF EXISTS {MYSQL_CONFIG['database']}")
        cursor.execute(f"CREATE DATABASE {MYSQL_CONFIG['database']}")
        cursor.execute(f"USE {MYSQL_CONFIG['database']}")
        print(f"Created MySQL database: {MYSQL_CONFIG['database']}")
        
        # Production Lines (Extrusion, Lacquer, Assembly)
        cursor.execute("""
            CREATE TABLE production_lines (
                line_id INT AUTO_INCREMENT PRIMARY KEY,
                line_code VARCHAR(20) UNIQUE NOT NULL,
                line_name VARCHAR(100),
                line_type VARCHAR(50), -- extrusion, lacquer_spray, assembly, quality_control
                facility VARCHAR(50),
                capacity_cans_per_hour DECIMAL(10,2),
                efficiency_target DECIMAL(5,2) DEFAULT 85.0,
                oee_target DECIMAL(5,2) DEFAULT 75.0,
                current_status VARCHAR(20) DEFAULT 'running',
                shift VARCHAR(20),
                supervisor_id INT,
                primary_alloy_type VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Equipment (Extrusion Presses, Lacquer Spray Systems, etc.)
        cursor.execute("""
            CREATE TABLE equipment (
                equipment_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_code VARCHAR(30) UNIQUE NOT NULL,
                equipment_name VARCHAR(150),
                equipment_type VARCHAR(50), -- extrusion_press, lacquer_booth, conveyor, oven
                line_id INT,
                manufacturer VARCHAR(100),
                model VARCHAR(100),
                serial_number VARCHAR(100),
                installation_date DATE,
                last_maintenance_date DATE,
                next_maintenance_date DATE,
                maintenance_frequency_days INT DEFAULT 30,
                status VARCHAR(20) DEFAULT 'operational',
                criticality VARCHAR(20) DEFAULT 'standard',
                location VARCHAR(100),
                capacity_rating DECIMAL(10,2),
                power_rating_kw DECIMAL(8,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Extrusion Process Data (Bottom Thickness Control)
        cursor.execute("""
            CREATE TABLE extrusion_process_data (
                process_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT NOT NULL,
                work_order_id INT,
                timestamp DATETIME NOT NULL,
                shift VARCHAR(20),
                operator_id INT,
                
                -- Process Parameters
                ram_pressure DECIMAL(8,2), -- bar
                billet_temperature DECIMAL(8,2), -- Celsius
                die_temperature DECIMAL(8,2), -- Celsius
                ram_speed DECIMAL(8,2), -- mm/s
                extrusion_force DECIMAL(10,2), -- kN
                material_flow_rate DECIMAL(8,2), -- kg/min
                
                -- Quality Measurements
                bottom_thickness DECIMAL(10,6), -- mm
                bottom_thickness_target DECIMAL(10,6), -- mm
                thickness_variance DECIMAL(10,6), -- mm
                wall_thickness DECIMAL(10,6), -- mm
                can_height DECIMAL(8,3), -- mm
                can_diameter DECIMAL(8,3), -- mm
                
                -- Quality Flags
                thickness_in_spec BOOLEAN DEFAULT TRUE,
                structural_integrity_pass BOOLEAN DEFAULT TRUE,
                visual_inspection_pass BOOLEAN DEFAULT TRUE,
                
                -- Environmental Conditions
                ambient_temperature DECIMAL(6,2),
                humidity DECIMAL(5,2),
                
                comments TEXT
            )
        """)
        
        # Lacquer Spray Process Data (Coating Quality Control)
        cursor.execute("""
            CREATE TABLE lacquer_spray_data (
                spray_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT NOT NULL,
                work_order_id INT,
                timestamp DATETIME NOT NULL,
                shift VARCHAR(20),
                operator_id INT,
                
                -- Spray Parameters
                flow_rate DECIMAL(8,3), -- L/min
                spray_pressure DECIMAL(8,2), -- bar
                nozzle_temperature DECIMAL(8,2), -- Celsius
                atomizing_pressure DECIMAL(8,2), -- bar
                line_speed DECIMAL(8,2), -- cans/min
                lacquer_viscosity DECIMAL(8,2), -- seconds
                
                -- Coating Quality
                coating_thickness DECIMAL(8,2), -- micrometers
                coating_thickness_target DECIMAL(8,2), -- micrometers
                coating_uniformity DECIMAL(5,3), -- ratio 0-1
                adhesion_rating VARCHAR(20), -- excellent, good, fair, poor
                metal_exposure_percent DECIMAL(6,3), -- %
                color_consistency DECIMAL(5,3), -- ratio 0-1
                
                -- Environmental Impact
                booth_temperature DECIMAL(6,2), -- Celsius
                booth_humidity DECIMAL(5,2), -- %
                air_velocity DECIMAL(6,2), -- m/s
                
                -- Quality Flags
                coating_quality_pass BOOLEAN DEFAULT TRUE,
                thickness_in_spec BOOLEAN DEFAULT TRUE,
                visual_inspection_pass BOOLEAN DEFAULT TRUE,
                
                comments TEXT
            )
        """)
        
        # Quality Control Inspections
        cursor.execute("""
            CREATE TABLE quality_inspections (
                inspection_id INT AUTO_INCREMENT PRIMARY KEY,
                work_order_id INT NOT NULL,
                line_id INT,
                equipment_id INT,
                inspection_datetime DATETIME NOT NULL,
                inspector_id INT,
                inspection_type VARCHAR(50), -- dimensional, visual, coating, pressure_test
                
                -- Inspection Results
                sample_size INT,
                pass_count INT,
                fail_count INT,
                pass_rate DECIMAL(5,2),
                
                -- Measurements
                measurement_1 DECIMAL(12,6), -- Primary measurement
                measurement_2 DECIMAL(12,6), -- Secondary measurement  
                measurement_3 DECIMAL(12,6), -- Tertiary measurement
                measurement_unit VARCHAR(20),
                
                -- Specifications
                lower_spec_limit DECIMAL(12,6),
                upper_spec_limit DECIMAL(12,6),
                target_value DECIMAL(12,6),
                
                -- Results
                overall_result VARCHAR(20), -- pass, fail, conditional
                defect_codes VARCHAR(200),
                corrective_action TEXT,
                
                lot_number VARCHAR(50),
                comments TEXT
            )
        """)
        
        # Production Schedules
        cursor.execute("""
            CREATE TABLE production_schedules (
                schedule_id INT AUTO_INCREMENT PRIMARY KEY,
                line_id INT NOT NULL,
                work_order_id INT NOT NULL,
                product_id INT,
                scheduled_start DATETIME,
                scheduled_end DATETIME,
                actual_start DATETIME,
                actual_end DATETIME,
                planned_quantity INT,
                actual_quantity INT DEFAULT 0,
                scheduled_duration_minutes INT,
                actual_duration_minutes INT,
                changeover_time_minutes INT DEFAULT 0,
                setup_time_minutes INT DEFAULT 0,
                efficiency DECIMAL(5,2),
                oee DECIMAL(5,2),
                status VARCHAR(30) DEFAULT 'scheduled',
                priority VARCHAR(20) DEFAULT 'normal',
                shift VARCHAR(20),
                supervisor_id INT,
                operator_id INT,
                comments TEXT
            )
        """)
        
        # Equipment Maintenance Records
        cursor.execute("""
            CREATE TABLE maintenance_records (
                maintenance_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT NOT NULL,
                maintenance_type VARCHAR(50), -- preventive, corrective, predictive
                work_order_number VARCHAR(30),
                scheduled_date DATETIME,
                actual_start DATETIME,
                actual_end DATETIME,
                technician_id INT,
                supervisor_id INT,
                
                -- Maintenance Details
                description TEXT,
                parts_replaced TEXT,
                fluids_changed TEXT,
                calibration_performed BOOLEAN DEFAULT FALSE,
                
                -- Costs
                labor_hours DECIMAL(6,2),
                parts_cost DECIMAL(10,2),
                total_cost DECIMAL(10,2),
                
                -- Impact
                downtime_minutes INT DEFAULT 0,
                performance_impact TEXT,
                
                status VARCHAR(20) DEFAULT 'completed',
                next_maintenance_date DATE,
                comments TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Equipment Alarms and Events
        cursor.execute("""
            CREATE TABLE equipment_alarms (
                alarm_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT NOT NULL,
                alarm_code VARCHAR(20),
                alarm_message TEXT,
                alarm_type VARCHAR(50), -- critical, warning, info
                alarm_category VARCHAR(50), -- process, mechanical, electrical, safety
                priority VARCHAR(20), -- high, medium, low
                occurred_datetime DATETIME NOT NULL,
                acknowledged_datetime DATETIME,
                cleared_datetime DATETIME,
                acknowledged_by INT,
                cleared_by INT,
                status VARCHAR(20) DEFAULT 'active',
                
                -- Process Context
                process_value DECIMAL(12,6),
                setpoint_value DECIMAL(12,6),
                deviation DECIMAL(12,6),
                
                corrective_action TEXT,
                downtime_minutes DECIMAL(8,2) DEFAULT 0,
                
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Material Consumption Tracking
        cursor.execute("""
            CREATE TABLE material_consumption (
                consumption_id INT AUTO_INCREMENT PRIMARY KEY,
                work_order_id INT,
                line_id INT,
                slug_id INT NOT NULL,
                consumption_datetime DATETIME NOT NULL,
                
                -- Consumption Data
                quantity_consumed_kg DECIMAL(12,4),
                quantity_consumed_slugs INT,
                scrap_quantity_kg DECIMAL(12,4) DEFAULT 0,
                scrap_rate DECIMAL(5,3) DEFAULT 0,
                
                -- Process Context
                shift VARCHAR(20),
                operator_id INT,
                lot_number VARCHAR(50),
                supplier_id INT,
                
                -- Efficiency Metrics
                yield_percentage DECIMAL(5,2),
                material_utilization DECIMAL(5,2),
                
                comments TEXT
            )
        """)
        
        # Shift Handover Reports
        cursor.execute("""
            CREATE TABLE shift_reports (
                report_id INT AUTO_INCREMENT PRIMARY KEY,
                line_id INT NOT NULL,
                shift_date DATE,
                shift VARCHAR(20), -- Day, Night, Swing
                supervisor_id INT,
                
                -- Production Summary
                production_target INT,
                production_actual INT,
                efficiency DECIMAL(5,2),
                oee DECIMAL(5,2),
                quality_rate DECIMAL(5,2),
                
                -- Issues and Events
                equipment_downtime_minutes INT DEFAULT 0,
                changeover_time_minutes INT DEFAULT 0,
                quality_issues_count INT DEFAULT 0,
                safety_incidents_count INT DEFAULT 0,
                
                -- Key Metrics
                scrap_rate DECIMAL(5,3),
                rework_rate DECIMAL(5,3),
                first_pass_yield DECIMAL(5,2),
                
                -- Notes
                major_issues TEXT,
                improvement_actions TEXT,
                next_shift_notes TEXT,
                
                created_by INT,
                created_datetime TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        self.conn.commit()
        cursor.close()
        print("Created all MySQL OT tables")
        
    def populate_ot_data(self):
        """Populate OT data with aluminum can manufacturing operational data"""
        cursor = self.conn.cursor()
        
        print("Populating OT data...")
        
        # 1. Populate Production Lines
        print("Inserting production lines...")
        lines_data = []
        
        line_types = ['extrusion', 'lacquer_spray', 'assembly', 'quality_control', 'packaging']
        alloy_types = ['1070', 'Advanced Alloy', '3104', '5182']
        
        for i in range(int(SCALE_FACTORS['production_lines'])):
            lines_data.append((
                f"LINE{i+1:03d}",
                f"Production Line {i+1:03d} - {random.choice(['Alpha', 'Beta', 'Gamma', 'Delta'])}",
                random.choice(line_types),
                f"Facility_{random.randint(1, 5)}",
                round(random.uniform(1000, 8000), 2),  # cans per hour
                round(random.uniform(80, 95), 2),
                round(random.uniform(70, 85), 2),
                random.choice(['running', 'stopped', 'maintenance', 'changeover']),
                random.choice(['Day', 'Night', 'Swing']),
                random.randint(1, 200),
                random.choice(alloy_types)
            ))
        
        cursor.executemany("""
            INSERT INTO production_lines (line_code, line_name, line_type, facility, capacity_cans_per_hour, efficiency_target, oee_target, current_status, shift, supervisor_id, primary_alloy_type)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, lines_data)
        
        # 2. Populate Equipment
        print("Inserting equipment...")
        equipment_data = []
        
        equipment_types = {
            'extrusion': ['extrusion_press', 'material_feeder', 'die_heater', 'trim_press'],
            'lacquer_spray': ['spray_booth', 'nozzle_system', 'lacquer_pump', 'oven'],
            'assembly': ['seamer', 'conveyor', 'palletizer', 'wrapper'],
            'quality_control': ['thickness_gauge', 'leak_tester', 'vision_system', 'weight_checker']
        }
        
        manufacturers = ['Siemens', 'ABB', 'Schneider Electric', 'Rockwell Automation', 'Mitsubishi', 'Honeywell']
        
        for i in range(int(SCALE_FACTORS['equipment_units'])):
            line_id = random.randint(1, SCALE_FACTORS['production_lines'])
            # Get line type to determine appropriate equipment
            eq_types = equipment_types[random.choice(list(equipment_types.keys()))]
            eq_type = random.choice(eq_types)
            
            equipment_data.append((
                f"EQ{i+1:05d}",
                f"{eq_type.title().replace('_', ' ')} Unit {i+1:05d}",
                eq_type,
                line_id,
                random.choice(manufacturers),
                f"Model-{fake.lexify('???')}-{random.randint(1000, 9999)}",
                fake.uuid4()[:16],
                fake.date_between(start_date='-10y', end_date='today'),
                fake.date_between(start_date='-30d', end_date='today'),
                fake.date_between(start_date='today', end_date='+60d'),
                random.choice([7, 14, 30, 60, 90]),
                random.choice(['operational', 'maintenance', 'standby', 'breakdown']),
                random.choice(['critical', 'important', 'standard']),
                f"Facility_{random.randint(1,5)}_Zone_{chr(65+random.randint(0,5))}",
                round(random.uniform(100, 10000), 2),
                round(random.uniform(5, 500), 2)
            ))
        
        # Insert in batches
        batch_size = 1000
        for i in range(0, len(equipment_data), batch_size):
            batch = equipment_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO equipment (equipment_code, equipment_name, equipment_type, line_id, manufacturer, model, serial_number, installation_date, last_maintenance_date, next_maintenance_date, maintenance_frequency_days, status, criticality, location, capacity_rating, power_rating_kw)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 3. Populate Extrusion Process Data (last 30 days)
        print("Inserting extrusion process data...")
        extrusion_data = []
        
        # Get extrusion equipment IDs
        cursor.execute("SELECT equipment_id FROM equipment WHERE equipment_type LIKE '%extrusion%' LIMIT 50")
        extrusion_equipment = [row[0] for row in cursor.fetchall()]
        
        start_date = datetime.datetime.now() - datetime.timedelta(days=30)
        
        for day in range(30):
            current_date = start_date + datetime.timedelta(days=day)
            
            # Generate data every 2 minutes during production hours (16 hours/day)
            for minute in range(0, 16*60, 2):
                timestamp = current_date + datetime.timedelta(minutes=minute)
                
                for eq_id in random.sample(extrusion_equipment, min(10, len(extrusion_equipment))):
                    # Simulate normal vs. problematic conditions
                    condition = random.choices(['normal', 'warning', 'critical'], weights=[80, 15, 5])[0]
                    
                    if condition == 'normal':
                        bottom_thickness = round(random.normalvariate(0.120, 0.008), 6)
                        thickness_variance = round(random.normalvariate(0, 0.003), 6)
                        ram_pressure = round(random.normalvariate(220, 15), 2)
                    elif condition == 'warning':
                        bottom_thickness = round(random.normalvariate(0.135, 0.015), 6)
                        thickness_variance = round(random.normalvariate(0, 0.008), 6)
                        ram_pressure = round(random.normalvariate(250, 25), 2)
                    else:  # critical
                        bottom_thickness = round(random.normalvariate(0.160, 0.025), 6)
                        thickness_variance = round(random.normalvariate(0, 0.015), 6)
                        ram_pressure = round(random.normalvariate(280, 35), 2)
                    
                    target_thickness = 0.120
                    
                    extrusion_data.append((
                        eq_id,
                        random.randint(1, 1000),  # work_order_id
                        timestamp,
                        random.choice(['Day', 'Night', 'Swing']),
                        random.randint(1, 500),  # operator_id
                        ram_pressure,
                        round(random.normalvariate(485, 20), 2),  # billet_temp
                        round(random.normalvariate(510, 15), 2),  # die_temp
                        round(random.normalvariate(8.5, 2.0), 2),  # ram_speed
                        round(random.normalvariate(2500, 300), 2),  # extrusion_force
                        round(random.normalvariate(15.5, 3.0), 2),  # material_flow_rate
                        bottom_thickness,
                        target_thickness,
                        thickness_variance,
                        round(random.normalvariate(0.110, 0.010), 6),  # wall_thickness
                        round(random.normalvariate(125.5, 2.5), 3),  # can_height
                        round(random.normalvariate(66.0, 1.0), 3),  # can_diameter
                        abs(bottom_thickness - target_thickness) <= 0.015,  # in_spec
                        condition != 'critical',  # structural_integrity
                        condition != 'critical',  # visual_inspection
                        round(random.normalvariate(22, 3), 2),  # ambient_temp
                        round(random.normalvariate(45, 8), 2),  # humidity
                        None
                    ))
                    
                    # Insert in batches to manage memory
                    if len(extrusion_data) >= 5000:
                        cursor.executemany("""
                            INSERT INTO extrusion_process_data (equipment_id, work_order_id, timestamp, shift, operator_id, ram_pressure, billet_temperature, die_temperature, ram_speed, extrusion_force, material_flow_rate, bottom_thickness, bottom_thickness_target, thickness_variance, wall_thickness, can_height, can_diameter, thickness_in_spec, structural_integrity_pass, visual_inspection_pass, ambient_temperature, humidity, comments)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """, extrusion_data)
                        extrusion_data = []
        
        # Insert remaining data
        if extrusion_data:
            cursor.executemany("""
                INSERT INTO extrusion_process_data (equipment_id, work_order_id, timestamp, shift, operator_id, ram_pressure, billet_temperature, die_temperature, ram_speed, extrusion_force, material_flow_rate, bottom_thickness, bottom_thickness_target, thickness_variance, wall_thickness, can_height, can_diameter, thickness_in_spec, structural_integrity_pass, visual_inspection_pass, ambient_temperature, humidity, comments)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, extrusion_data)
        
        # 4. Populate Lacquer Spray Data
        print("Inserting lacquer spray data...")
        lacquer_data = []
        
        # Get lacquer equipment IDs
        cursor.execute("SELECT equipment_id FROM equipment WHERE equipment_type LIKE '%lacquer%' OR equipment_type LIKE '%spray%' LIMIT 50")
        lacquer_equipment = [row[0] for row in cursor.fetchall()]
        
        if not lacquer_equipment:  # If no lacquer equipment found, use some random equipment
            cursor.execute("SELECT equipment_id FROM equipment LIMIT 50")
            lacquer_equipment = [row[0] for row in cursor.fetchall()]
        
        for day in range(30):
            current_date = start_date + datetime.timedelta(days=day)
            
            # Generate data every 5 minutes during production hours
            for minute in range(0, 16*60, 5):
                timestamp = current_date + datetime.timedelta(minutes=minute)
                
                for eq_id in random.sample(lacquer_equipment, min(5, len(lacquer_equipment))):
                    coating_thickness = round(random.normalvariate(12.0, 1.5), 2)  # micrometers
                    coating_uniformity = round(random.uniform(0.85, 0.98), 3)
                    
                    lacquer_data.append((
                        eq_id,
                        random.randint(1, 1000),  # work_order_id
                        timestamp,
                        random.choice(['Day', 'Night', 'Swing']),
                        random.randint(1, 500),  # operator_id
                        round(random.normalvariate(2.5, 0.3), 3),  # flow_rate
                        round(random.normalvariate(3.5, 0.4), 2),  # spray_pressure
                        round(random.normalvariate(25, 2), 2),  # nozzle_temperature
                        round(random.normalvariate(4.0, 0.5), 2),  # atomizing_pressure
                        round(random.normalvariate(150, 20), 2),  # line_speed
                        round(random.normalvariate(18, 2), 2),  # lacquer_viscosity
                        coating_thickness,
                        12.0,  # coating_thickness_target
                        coating_uniformity,
                        random.choice(['excellent', 'good', 'fair']) if coating_uniformity > 0.9 else 'poor',
                        round(random.uniform(0, 2), 3),  # metal_exposure_percent
                        round(random.uniform(0.9, 0.99), 3),  # color_consistency
                        round(random.normalvariate(24, 2), 2),  # booth_temperature
                        round(random.normalvariate(50, 5), 2),  # booth_humidity
                        round(random.normalvariate(2.0, 0.3), 2),  # air_velocity
                        abs(coating_thickness - 12.0) <= 2.0,  # coating_quality_pass
                        abs(coating_thickness - 12.0) <= 2.0,  # thickness_in_spec
                        coating_uniformity > 0.85,  # visual_inspection_pass
                        None
                    ))
                    
                    # Insert in batches
                    if len(lacquer_data) >= 5000:
                        cursor.executemany("""
                            INSERT INTO lacquer_spray_data (equipment_id, work_order_id, timestamp, shift, operator_id, flow_rate, spray_pressure, nozzle_temperature, atomizing_pressure, line_speed, lacquer_viscosity, coating_thickness, coating_thickness_target, coating_uniformity, adhesion_rating, metal_exposure_percent, color_consistency, booth_temperature, booth_humidity, air_velocity, coating_quality_pass, thickness_in_spec, visual_inspection_pass, comments)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """, lacquer_data)
                        lacquer_data = []
        
        if lacquer_data:
            cursor.executemany("""
                INSERT INTO lacquer_spray_data (equipment_id, work_order_id, timestamp, shift, operator_id, flow_rate, spray_pressure, nozzle_temperature, atomizing_pressure, line_speed, lacquer_viscosity, coating_thickness, coating_thickness_target, coating_uniformity, adhesion_rating, metal_exposure_percent, color_consistency, booth_temperature, booth_humidity, air_velocity, coating_quality_pass, thickness_in_spec, visual_inspection_pass, comments)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, lacquer_data)
        
        # 5. Populate Quality Inspections
        print("Inserting quality inspections...")
        quality_data = []
        
        for _ in range(10000):  # 10000 quality inspections
            inspection_date = fake.date_time_between(start_date='-30d', end_date='now')
            sample_size = random.randint(10, 100)
            pass_count = int(sample_size * random.uniform(0.85, 0.99))
            
            quality_data.append((
                random.randint(1, 1000),  # work_order_id
                random.randint(1, SCALE_FACTORS['production_lines']),  # line_id
                random.randint(1, 500),  # equipment_id
                inspection_date,
                random.randint(1, 100),  # inspector_id
                random.choice(['dimensional', 'visual', 'coating', 'pressure_test']),
                sample_size,
                pass_count,
                sample_size - pass_count,
                round((pass_count / sample_size) * 100, 2),
                round(random.normalvariate(0.120, 0.008), 6),  # measurement_1
                round(random.normalvariate(0.110, 0.005), 6),  # measurement_2
                round(random.normalvariate(66.0, 0.5), 6),  # measurement_3
                'mm',
                0.105,  # lower_spec_limit
                0.135,  # upper_spec_limit
                0.120,  # target_value
                'pass' if pass_count/sample_size > 0.95 else 'fail',
                None if pass_count/sample_size > 0.95 else 'DIM001,VIS003',
                None if pass_count/sample_size > 0.95 else 'Rework required',
                f"LOT{random.randint(10000, 99999)}",
                None
            ))
        
        # Insert in batches
        for i in range(0, len(quality_data), batch_size):
            batch = quality_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO quality_inspections (work_order_id, line_id, equipment_id, inspection_datetime, inspector_id, inspection_type, sample_size, pass_count, fail_count, pass_rate, measurement_1, measurement_2, measurement_3, measurement_unit, lower_spec_limit, upper_spec_limit, target_value, overall_result, defect_codes, corrective_action, lot_number, comments)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 6. Populate Production Schedules
        print("Inserting production schedules...")
        schedule_data = []
        
        for _ in range(5000):  # 5000 production schedules
            scheduled_start = fake.date_time_between(start_date='-30d', end_date='+7d')
            duration_minutes = random.randint(60, 480)
            scheduled_end = scheduled_start + datetime.timedelta(minutes=duration_minutes)
            
            status = random.choice(['scheduled', 'in_progress', 'completed', 'delayed'])
            actual_start = scheduled_start + datetime.timedelta(minutes=random.randint(-30, 30)) if status != 'scheduled' else None
            actual_end = actual_start + datetime.timedelta(minutes=duration_minutes + random.randint(-60, 120)) if actual_start else None
            
            planned_qty = random.randint(5000, 50000)
            actual_qty = int(planned_qty * random.uniform(0.85, 1.05)) if status == 'completed' else 0
            
            schedule_data.append((
                random.randint(1, SCALE_FACTORS['production_lines']),
                random.randint(1, 1000),  # work_order_id
                random.randint(1, 500),  # product_id
                scheduled_start,
                scheduled_end,
                actual_start,
                actual_end,
                planned_qty,
                actual_qty,
                duration_minutes,
                int((actual_end - actual_start).total_seconds() / 60) if actual_end and actual_start else None,
                random.randint(15, 120),  # changeover_time
                random.randint(10, 60),  # setup_time
                round(random.uniform(75, 95), 2) if status == 'completed' else None,
                round(random.uniform(65, 85), 2) if status == 'completed' else None,
                status,
                random.choice(['high', 'normal', 'low']),
                random.choice(['Day', 'Night', 'Swing']),
                random.randint(1, 200),  # supervisor_id
                random.randint(1, 500),  # operator_id
                None
            ))
        
        # Insert in batches
        for i in range(0, len(schedule_data), batch_size):
            batch = schedule_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO production_schedules (line_id, work_order_id, product_id, scheduled_start, scheduled_end, actual_start, actual_end, planned_quantity, actual_quantity, scheduled_duration_minutes, actual_duration_minutes, changeover_time_minutes, setup_time_minutes, efficiency, oee, status, priority, shift, supervisor_id, operator_id, comments)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 7. Populate Maintenance Records
        print("Inserting maintenance records...")
        maintenance_data = []
        
        cursor.execute("SELECT equipment_id FROM equipment")
        all_equipment_ids = [row[0] for row in cursor.fetchall()]
        
        for _ in range(3000):  # 3000 maintenance records
            equipment_id = random.choice(all_equipment_ids)
            scheduled_date = fake.date_time_between(start_date='-180d', end_date='+30d')
            actual_start = scheduled_date + datetime.timedelta(hours=random.randint(-2, 4))
            duration_hours = random.uniform(0.5, 8)
            
            maintenance_data.append((
                equipment_id,
                random.choice(['preventive', 'corrective', 'predictive']),
                f"WO{random.randint(100000, 999999)}",
                scheduled_date,
                actual_start,
                actual_start + datetime.timedelta(hours=duration_hours),
                random.randint(1, 50),  # technician_id
                random.randint(1, 20),  # supervisor_id
                fake.sentence(nb_words=10),
                fake.sentence(nb_words=8) if random.random() > 0.5 else None,
                random.choice(['Oil change', 'Coolant refill', 'Hydraulic fluid', None]),
                random.choice([True, False]),
                round(duration_hours, 2),
                round(random.uniform(50, 2000), 2),
                round(random.uniform(100, 3000), 2),
                int(duration_hours * 60),
                random.choice(['Minor', 'Moderate', 'Significant', None]),
                'completed',
                fake.date_between(start_date='today', end_date='+90d'),
                None
            ))
        
        # Insert in batches
        for i in range(0, len(maintenance_data), batch_size):
            batch = maintenance_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO maintenance_records (equipment_id, maintenance_type, work_order_number, scheduled_date, actual_start, actual_end, technician_id, supervisor_id, description, parts_replaced, fluids_changed, calibration_performed, labor_hours, parts_cost, total_cost, downtime_minutes, performance_impact, status, next_maintenance_date, comments)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 8. Populate Equipment Alarms
        print("Inserting equipment alarms...")
        alarm_data = []
        
        alarm_codes = {
            'TEMP_HIGH': 'High temperature detected',
            'PRESS_LOW': 'Low pressure alarm',
            'VIB_EXCESS': 'Excessive vibration',
            'MOTOR_FAULT': 'Motor fault detected',
            'EMRG_STOP': 'Emergency stop activated'
        }
        
        for _ in range(5000):  # 5000 alarms
            occurred_time = fake.date_time_between(start_date='-30d', end_date='now')
            alarm_code = random.choice(list(alarm_codes.keys()))
            status = random.choice(['active', 'acknowledged', 'cleared'])
            
            alarm_data.append((
                random.choice(all_equipment_ids),
                alarm_code,
                alarm_codes[alarm_code],
                random.choice(['critical', 'warning', 'info']),
                random.choice(['process', 'mechanical', 'electrical', 'safety']),
                random.choice(['high', 'medium', 'low']),
                occurred_time,
                occurred_time + datetime.timedelta(minutes=random.randint(1, 30)) if status != 'active' else None,
                occurred_time + datetime.timedelta(minutes=random.randint(30, 180)) if status == 'cleared' else None,
                random.randint(1, 100) if status != 'active' else None,
                random.randint(1, 100) if status == 'cleared' else None,
                status,
                round(random.uniform(0, 100), 6),
                round(random.uniform(0, 100), 6),
                round(random.uniform(-10, 10), 6),
                fake.sentence(nb_words=8) if status == 'cleared' else None,
                round(random.uniform(0, 120), 2) if status == 'cleared' else 0
            ))
        
        # Insert in batches
        for i in range(0, len(alarm_data), batch_size):
            batch = alarm_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO equipment_alarms (equipment_id, alarm_code, alarm_message, alarm_type, alarm_category, priority, occurred_datetime, acknowledged_datetime, cleared_datetime, acknowledged_by, cleared_by, status, process_value, setpoint_value, deviation, corrective_action, downtime_minutes)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 9. Populate Material Consumption
        print("Inserting material consumption...")
        consumption_data = []
        
        for _ in range(8000):  # 8000 consumption records
            consumption_datetime = fake.date_time_between(start_date='-30d', end_date='now')
            quantity_kg = round(random.uniform(100, 1000), 4)
            scrap_kg = round(quantity_kg * random.uniform(0.01, 0.05), 4)
            
            consumption_data.append((
                random.randint(1, 1000),  # work_order_id
                random.randint(1, SCALE_FACTORS['production_lines']),
                random.randint(1, 100),  # slug_id
                consumption_datetime,
                quantity_kg,
                int(quantity_kg / 0.15),  # quantity_slugs
                scrap_kg,
                round(scrap_kg / quantity_kg, 3),
                random.choice(['Day', 'Night', 'Swing']),
                random.randint(1, 500),  # operator_id
                f"LOT{random.randint(10000, 99999)}",
                random.randint(1, 50),  # supplier_id
                round((1 - scrap_kg/quantity_kg) * 100, 2),
                round(random.uniform(85, 98), 2),
                None
            ))
        
        # Insert in batches
        for i in range(0, len(consumption_data), batch_size):
            batch = consumption_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO material_consumption (work_order_id, line_id, slug_id, consumption_datetime, quantity_consumed_kg, quantity_consumed_slugs, scrap_quantity_kg, scrap_rate, shift, operator_id, lot_number, supplier_id, yield_percentage, material_utilization, comments)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # 10. Populate Shift Reports
        print("Inserting shift reports...")
        shift_data = []
        
        for day in range(30):  # Last 30 days
            shift_date = datetime.date.today() - datetime.timedelta(days=day)
            
            for line_id in range(1, min(50, SCALE_FACTORS['production_lines']) + 1):  # First 50 lines
                for shift in ['Day', 'Night', 'Swing']:
                    production_target = random.randint(10000, 50000)
                    production_actual = int(production_target * random.uniform(0.85, 1.05))
                    
                    shift_data.append((
                        line_id,
                        shift_date,
                        shift,
                        random.randint(1, 200),  # supervisor_id
                        production_target,
                        production_actual,
                        round((production_actual / production_target) * 100, 2),
                        round(random.uniform(65, 85), 2),  # oee
                        round(random.uniform(90, 98), 2),  # quality_rate
                        random.randint(0, 120),  # downtime_minutes
                        random.randint(0, 60),  # changeover_time
                        random.randint(0, 10),  # quality_issues
                        random.randint(0, 2),  # safety_incidents
                        round(random.uniform(0.01, 0.05), 3),  # scrap_rate
                        round(random.uniform(0.005, 0.02), 3),  # rework_rate
                        round(random.uniform(85, 95), 2),  # first_pass_yield
                        fake.sentence(nb_words=10) if random.random() > 0.7 else None,
                        fake.sentence(nb_words=8) if random.random() > 0.8 else None,
                        fake.sentence(nb_words=6) if random.random() > 0.9 else None,
                        random.randint(1, 200)  # created_by
                    ))
        
        # Insert in batches
        for i in range(0, len(shift_data), batch_size):
            batch = shift_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO shift_reports (line_id, shift_date, shift, supervisor_id, production_target, production_actual, efficiency, oee, quality_rate, equipment_downtime_minutes, changeover_time_minutes, quality_issues_count, safety_incidents_count, scrap_rate, rework_rate, first_pass_yield, major_issues, improvement_actions, next_shift_notes, created_by)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)


        self.conn.commit()
        cursor.close()
        print("Completed OT data population")

class MongoDBSensorData:
    """Handles Sensor data in MongoDB for predictive maintenance and process control"""
    
    def __init__(self, db_manager):
        self.db_manager = db_manager
        self.db = db_manager.mongo_db
    
    def create_collections(self):
        """Create MongoDB collections for sensor data"""
        # Drop and recreate database
        self.db_manager.mongo_client.drop_database(MONGODB_CONFIG['database'])
        self.db = self.db_manager.mongo_client[MONGODB_CONFIG['database']]
        print(f"Created MongoDB database: {MONGODB_CONFIG['database']}")
    
    def populate_sensor_data(self):
        """Populate sensor data for aluminum can manufacturing"""
        print("Populating sensor data...")
        
        start_date = datetime.datetime.now() - datetime.timedelta(days=30)
        
        # 1. Environmental Sensors (Temperature, Humidity for Lacquer Control)
        print("Inserting environmental sensor data...")
        environmental_data = []
        
        for day in range(30):
            current_date = start_date + datetime.timedelta(days=day)
            
            # Generate readings every 1 minute
            for minute in range(1440):  # 24 hours * 60 minutes
                timestamp = current_date + datetime.timedelta(minutes=minute)
                
                # 100 environmental monitoring points across facilities
                for sensor_id in range(100):
                    # Simulate daily temperature cycles
                    hour = (minute // 60) % 24
                    daily_temp_variation = 3 * np.sin(2 * np.pi * hour / 24)
                    base_temp = 22 + daily_temp_variation
                    
                    doc = {
                        'sensor_id': f'ENV_{sensor_id+1:03d}',
                        'sensor_type': 'environmental',
                        'location': f'Facility_{random.randint(1,5)}_Zone_{chr(65+random.randint(0,9))}',
                        'line_id': f'LINE{random.randint(1,150):03d}',
                        'timestamp': timestamp,
                        'readings': {
                            'temperature': round(base_temp + random.normalvariate(0, 1.5), 2),
                            'humidity': round(random.normalvariate(45, 8), 2),
                            'pressure': round(random.normalvariate(1013, 5), 2),
                            'air_velocity': round(random.normalvariate(1.2, 0.3), 2)
                        },
                        'alarms': {
                            'temperature_alarm': False,
                            'humidity_alarm': False,
                            'pressure_alarm': False
                        }
                    }
                    environmental_data.append(doc)
                
                # Insert in batches
                if len(environmental_data) >= 10000:
                    self.db.environmental_sensors.insert_many(environmental_data)
                    environmental_data = []
        
        if environmental_data:
            self.db.environmental_sensors.insert_many(environmental_data)
        
        # 2. Vibration Sensors (Predictive Maintenance)
        print("Inserting vibration sensor data...")
        vibration_data = []
        
        # Equipment health simulation
        equipment_health = {}
        for i in range(500):
            equipment_health[f'EQ{i+1:05d}'] = {
                'condition': random.choice(['healthy', 'degrading', 'failing']),
                'degradation_rate': random.uniform(0.001, 0.01)
            }
        
        for day in range(30):
            current_date = start_date + datetime.timedelta(days=day)
            
            # Generate readings every 30 seconds for critical equipment
            for reading in range(2880):  # 24 hours * 60 minutes * 2 per minute
                timestamp = current_date + datetime.timedelta(seconds=reading * 30)
                
                for i in range(200):  # Monitor 200 critical equipment pieces
                    equipment_id = f'EQ{i+1:05d}'
                    health_info = equipment_health[equipment_id]
                    
                    # Simulate equipment degradation over time
                    days_passed = day + 1
                    degradation_factor = 1 + (health_info['degradation_rate'] * days_passed)
                    
                    if health_info['condition'] == 'healthy':
                        base_vibration = random.normalvariate(1.2, 0.2)
                        base_temperature = random.normalvariate(55, 5)
                    elif health_info['condition'] == 'degrading':
                        base_vibration = random.normalvariate(2.5, 0.5) * degradation_factor
                        base_temperature = random.normalvariate(68, 8) * degradation_factor
                    else:  # failing
                        base_vibration = random.normalvariate(4.2, 1.0) * degradation_factor
                        base_temperature = random.normalvariate(85, 12) * degradation_factor
                    
                    # Calculate remaining useful life
                    if base_vibration > 4.0 or base_temperature > 80:
                        rul_days = random.randint(1, 15)
                        health_score = random.uniform(10, 30)
                    elif base_vibration > 2.5 or base_temperature > 70:
                        rul_days = random.randint(15, 60)
                        health_score = random.uniform(30, 60)
                    else:
                        rul_days = random.randint(60, 365)
                        health_score = random.uniform(60, 95)
                    
                    doc = {
                        'sensor_id': f'VIB_{i+1:04d}',
                        'sensor_type': 'vibration_monitoring',
                        'equipment_id': equipment_id,
                        'equipment_type': random.choice(['extrusion_press', 'lacquer_pump', 'conveyor_motor', 'compressor']),
                        'line_id': f'LINE{random.randint(1,150):03d}',
                        'timestamp': timestamp,
                        'vibration_data': {
                            'velocity_rms': round(max(0.1, base_vibration), 3),
                            'acceleration_peak': round(max(1.0, base_vibration * 8), 2),
                            'frequency_peak': round(random.uniform(30, 180), 1),
                            'crest_factor': round(random.uniform(2.8, 6.5), 2),
                            'kurtosis': round(random.uniform(3.0, 8.5), 2)
                        },
                        'temperature_data': {
                            'bearing_temp': round(max(20, base_temperature), 1),
                            'housing_temp': round(max(18, base_temperature - 8), 1),
                            'ambient_temp': round(random.normalvariate(22, 3), 1)
                        },
                        'analysis_results': {
                            'health_score': round(health_score, 1),
                            'remaining_useful_life_days': rul_days,
                            'fault_probability': round(min(1.0, (100 - health_score) / 100), 3),
                            'recommended_action': 'monitor' if health_score > 70 else 'inspect' if health_score > 40 else 'schedule_maintenance'
                        },
                        'alarm_conditions': {
                            'vibration_alarm': base_vibration > 3.5,
                            'temperature_alarm': base_temperature > 75,
                            'overall_condition': health_info['condition']
                        }
                    }
                    vibration_data.append(doc)
                
                # Insert in batches
                if len(vibration_data) >= 5000:
                    self.db.vibration_sensors.insert_many(vibration_data)
                    vibration_data = []
        
        if vibration_data:
            self.db.vibration_sensors.insert_many(vibration_data)
        
        print("Completed sensor data population")

def main():
    """Main function to orchestrate the data generation"""
    
    print("=" * 80)
    print("TRIVIUM ALUMINUM CAN MANUFACTURING DATA GENERATOR")
    print("=" * 80)
    print(f"Scale: $50B production factory")
    print(f"Production Lines: {SCALE_FACTORS['production_lines']}")
    print(f"Equipment Units: {SCALE_FACTORS['equipment_units']}")
    print(f"Work Orders: {SCALE_FACTORS['work_orders']:,}")
    print(f"Suppliers: {SCALE_FACTORS['suppliers']}")
    print(f"Aluminum Alloys: {SCALE_FACTORS['aluminum_alloys']}")
    print(f"Slug Dimensions: {len(SLUG_DIMENSIONS)} types")
    
    # Initialize database manager
    db_manager = DatabaseManager()
    db_manager.connect_all()
    
    try:
        # Create and populate PostgreSQL IT data
        print("\n" + "="*50)
        print("POSTGRESQL IT DATA (ERP, Supply Chain, Financial)")
        print("="*50)
        pg_handler = PostgreSQLITData(db_manager)
        pg_handler.create_database_and_tables()
        pg_handler.populate_it_data()
        
        # Create and populate MySQL OT data  
        print("\n" + "="*50)
        print("MYSQL OT DATA (Production Operations)")
        print("="*50)
        mysql_handler = MySQLOTData(db_manager)
        mysql_handler.create_database_and_tables()
        mysql_handler.populate_ot_data()
        
        # Create and populate MongoDB sensor data
        print("\n" + "="*50)
        print("MONGODB SENSOR DATA (IoT, Predictive Maintenance)")
        print("="*50)
        mongo_handler = MongoDBSensorData(db_manager)
        mongo_handler.create_collections()
        mongo_handler.populate_sensor_data()
        
        print("\n" + "="*80)
        print("DATA GENERATION COMPLETED SUCCESSFULLY")
        print("="*80)
        print("✅ PostgreSQL: Aluminum slug supply chain, MRP, procurement")
        print("✅ MySQL: Extrusion, lacquer spraying, quality control operations")  
        print("✅ MongoDB: Environmental, vibration, predictive maintenance sensors")
        print(f"✅ Total Scale: {SCALE_FACTORS['work_orders']:,} work orders")
        print(f"✅ Inventory: {SCALE_FACTORS['inventory_locations']:,} locations")
        print(f"✅ Sensor Data: ~{2000000 * 30:,} readings (30 days)")
        print("✅ Covers all Trivium use cases: Supply Chain, Lacquer, Extrusion, Predictive Maintenance")
        
    except Exception as e:
        print(f"❌ Error during data generation: {e}")
        import traceback
        traceback.print_exc()
        
    finally:
        db_manager.close_all()
        print("🔒 Database connections closed")

if __name__ == "__main__":
    main()