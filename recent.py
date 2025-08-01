import psycopg2
import pymongo
import random
import datetime
import uuid
import numpy as np
from faker import Faker
import json
from decimal import Decimal
from bson import ObjectId
import time
import mysql.connector
fake = Faker()
import math
import datetime


# Configuration
POSTGRES_CONFIG = {
    'host': 'localhost',
    'database': 'manufacturing_complete_ontology',
    'user': 'postgres',
    'password': 'harish9@HY',
    'port': 5432
}

MYSQL_CONFIG = {
    'host': 'localhost',
    'database': 'manufacturing_operational_ontology',
    'user': 'root',
    'password': 'harish9@HY',
    'port': 3306,
    'connection_timeout': 3600,
    'autocommit': True,
    'sql_mode': 'TRADITIONAL'
}

MONGODB_CONFIG = {
    'host': 'localhost',
    'port': 27017,
    'database': 'manufacturing_iot_ontology'
}

SCALE_FACTORS = {
    # Master Data Ontologies
    'materials': 100000,
    'vendors': 5000,
    'customers': 10000,
    'contractors': 2000,
    'freight_carriers': 500,
    'banks': 200,
    'insurance_companies': 150,
    'government_agencies': 300,
    'certification_bodies': 100,
    'testing_laboratories': 250,
    'technology_partners': 400,
    'utility_providers': 300,
    'environmental_services': 200,
    
    # Hierarchical Ontologies
    'corporations': 1,
    'factories': 15,
    'plants': 25,
    'production_lines': 800,
    'departments': 500,
    'cost_centers': 1000,
    'business_units': 50,
    'legal_entities': 10,
    
    # Role-based Ontologies
    'employees': 150000,
    'ceos': 5,
    'coos': 10,
    'cfos': 8,
    'plant_managers': 25,
    'operations_managers': 100,
    'production_supervisors': 500,
    'quality_managers': 75,
    'quality_inspectors': 300,
    'process_engineers': 200,
    'industrial_engineers': 150,
    'maintenance_managers': 50,
    'maintenance_technicians': 800,
    'machine_operators': 2000,
    'production_workers': 5000,
    'warehouse_managers': 30,
    'logistics_coordinators': 150,
    'purchasing_managers': 40,
    'procurement_specialists': 120,
    'hr_managers': 25,
    'hr_specialists': 80,
    'finance_managers': 35,
    'controllers': 60,
    'sales_managers': 50,
    'sales_representatives': 200,
    'customer_service_reps': 150,
    'it_managers': 20,
    'it_support_specialists': 100,
    
    # Transactional Ontologies
    'purchase_contracts': 10000,
    'sales_contracts': 12000,
    'service_contracts': 8000,
    'projects': 5000,
    'payment_records': 150000,
    'shipment_headers': 80000,
    'permits_licenses': 2000,
    'audit_records': 5000,
    'calibration_records': 15000,
    'training_records': 50000,
    'purchase_orders': 150000,
    'sales_orders': 180000,
    'invoices': 300000,
    
    # Financial Ontologies
    'gl_accounts': 500,
    'cost_elements': 200,
    'profit_centers': 100,
    
    # Document Management
    'documents': 100000,
    'document_types': 50,
    
    # Equipment Ontologies (MySQL Operational)
    'production_machines': 15000,
    'sensors': 25000,
    'tools': 50000,
    'conveyor_systems': 2000,
    'storage_tanks': 1500,
    'pumps': 8000,
    'valves': 25000,
    'motors': 30000,
    'robots': 1200,
    'agvs': 300,
    'hmi_panels': 3000,
    'plcs': 5000,
    'variable_frequency_drives': 10000,
    
    # Operational Transactional Ontologies (MySQL)
    'work_orders': 20000,
    'work_order_operations': 200000,
    'quality_inspections': 15000,
    'quality_inspection_results': 500000,
    'maintenance_orders': 80000,
    'maintenance_tasks': 320000,
    'production_performance': 50000,
    'batch_records': 75000,
    'batch_record_details': 300000,
    'equipment_utilization': 150000,
    'shift_schedules': 25000,
    'downtime_tracking': 40000,
    'process_parameters': 100000,
    'recipe_management': 5000,
    'recipe_steps': 25000,
    'energy_consumption': 200000,
    'material_consumption': 500000,
    'quality_events': 30000,
    'inventory_transactions': 1000000,
    'stock_on_hand': 200000,
    'warehouse_operations': 300000,
    'shipping_documentation': 150000,
    'cost_tracking': 100000,
    'kpi_metrics': 50000,
    'compliance_tracking': 20000,
    'change_management': 15000,
    'document_control': 75000,
    'process_control_loops': 10000,
    'alarm_management': 200000,
    'spc_control_charts': 50000,
    'calibration_management': 25000,
    'supplier_performance': 15000,
    'production_scheduling': 100000,
    'waste_management': 40000,
    'training_matrix': 75000,
    'customer_complaints': 10000,
    'innovation_projects': 2000,
    
    # Other (Legacy)
    'components': 500000,
    'machines': 25000,
    'bom_items': 1000000,
    'inventory_locations': 10000
}

IOT_SCALE_FACTORS = {
    # IoT Device Ontologies
    'sensor_readings_per_day': 1440,  # Every minute
    'sensors_count': 25000,
    'device_diagnostics_per_day': 288,  # Every 5 minutes
    'devices_count': 15000,
    'data_collection_days': 30,
    
    # Environmental Master Data
    'geographic_locations': 5000,
    'weather_stations': 500,
    'climate_zones': 100,
    'hvac_systems': 2000,
    'air_quality_stations': 1000,
    'building_systems': 1500,
    'clean_rooms': 300,
    'compressed_air_systems': 800,
    'utility_systems': 1200,
    'energy_meters': 5000,
    'water_systems': 600,
    'waste_tracking_points': 400,
    'environmental_monitoring_points': 2000,
    
    # Time-series Environmental Data
    'weather_readings_per_hour': 1,
    'air_quality_readings_per_hour': 4,
    'energy_readings_per_hour': 12,
    'water_readings_per_hour': 4,
    'hvac_readings_per_minute': 1,
    'building_readings_per_minute': 2
}

class PostgreSQLCompleteOntology:
    """Handles complete PostgreSQL ontology creation and population"""
    
    def __init__(self):
        self.conn = None
        
    def connect(self):
        """Connect to PostgreSQL"""
        try:
            # First try to connect to the target database
            try:
                self.conn = psycopg2.connect(**POSTGRES_CONFIG)
                print("✅ Connected to PostgreSQL")
            except psycopg2.OperationalError:
                # If database doesn't exist, create it
                self.create_database()
                self.conn = psycopg2.connect(**POSTGRES_CONFIG)
                print("✅ Connected to new PostgreSQL database")
        except Exception as e:
            print(f"❌ Database connection error: {e}")
            raise
            
    def create_database(self):
        """Create the database if it doesn't exist"""
        temp_config = POSTGRES_CONFIG.copy()
        temp_config['database'] = 'postgres'
        
        temp_conn = psycopg2.connect(**temp_config)
        temp_conn.autocommit = True
        cursor = temp_conn.cursor()
        
        # Drop existing connections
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
        print(f"✅ Created database: {POSTGRES_CONFIG['database']}")
        
    def create_all_tables(self):
        """Create all 86 PostgreSQL tables in correct dependency order"""
        cursor = self.conn.cursor()
        
        print("\n🏗️  Creating PostgreSQL tables...")
        
        # HIERARCHICAL ONTOLOGIES FIRST (no dependencies)
        
        # 1. Corporation (top of hierarchy)
        cursor.execute("""
            CREATE TABLE corporations (
                corporation_id SERIAL PRIMARY KEY,
                corporation_code VARCHAR(50) UNIQUE NOT NULL,
                corporation_name VARCHAR(200) NOT NULL,
                legal_structure VARCHAR(50),
                headquarters_location VARCHAR(200),
                incorporation_date DATE,
                stock_exchange_listing VARCHAR(100),
                ticker_symbol VARCHAR(10),
                number_of_employees INTEGER,
                annual_revenue DECIMAL(18,2),
                annual_profit DECIMAL(18,2),
                market_capitalization DECIMAL(18,2),
                total_assets DECIMAL(18,2),
                total_liabilities DECIMAL(18,2),
                shareholders_equity DECIMAL(18,2),
                number_of_factories INTEGER,
                global_presence TEXT,
                business_segments TEXT,
                product_portfolio TEXT,
                competitive_position VARCHAR(50),
                market_share DECIMAL(5,2),
                innovation_index DECIMAL(5,2),
                sustainability_index DECIMAL(5,2),
                governance_rating VARCHAR(20),
                risk_rating VARCHAR(20),
                credit_rating VARCHAR(20),
                esg_score DECIMAL(5,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 2. Factory
        cursor.execute("""
            CREATE TABLE factories (
                factory_id SERIAL PRIMARY KEY,
                factory_code VARCHAR(50) UNIQUE NOT NULL,
                factory_name VARCHAR(200) NOT NULL,
                factory_type VARCHAR(50),
                corporation_id INTEGER REFERENCES corporations(corporation_id),
                location VARCHAR(200),
                country VARCHAR(100),
                region VARCHAR(100),
                established_date DATE,
                total_area DECIMAL(12,2),
                built_up_area DECIMAL(12,2),
                production_area DECIMAL(12,2),
                storage_area DECIMAL(12,2),
                office_area DECIMAL(12,2),
                number_of_buildings INTEGER,
                number_of_production_lines INTEGER,
                total_employees INTEGER,
                production_capacity DECIMAL(15,4),
                annual_production DECIMAL(15,4),
                capacity_utilization DECIMAL(5,2),
                energy_consumption DECIMAL(12,2),
                water_consumption DECIMAL(12,2),
                waste_generation DECIMAL(12,2),
                environmental_certifications VARCHAR(200),
                safety_certifications VARCHAR(200),
                quality_certifications VARCHAR(200),
                automation_level VARCHAR(50),
                technology_adoption_level VARCHAR(50),
                sustainability_rating VARCHAR(20),
                operational_excellence_score DECIMAL(5,2),
                customer_satisfaction_score DECIMAL(5,2),
                financial_performance_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 3. Plant
        cursor.execute("""
            CREATE TABLE plants (
                plant_id SERIAL PRIMARY KEY,
                plant_code VARCHAR(20) UNIQUE NOT NULL,
                plant_name VARCHAR(200) NOT NULL,
                plant_description TEXT,
                factory_id INTEGER REFERENCES factories(factory_id),
                corporation_id INTEGER REFERENCES corporations(corporation_id),
                country VARCHAR(100),
                region VARCHAR(100),
                city VARCHAR(100),
                postal_code VARCHAR(20),
                street_address TEXT,
                plant_category VARCHAR(50),
                factory_calendar VARCHAR(20),
                time_zone VARCHAR(50),
                language VARCHAR(20),
                currency VARCHAR(10),
                planning_plant VARCHAR(20),
                production_capacity DECIMAL(15,4),
                capacity_utilization DECIMAL(5,2),
                employee_count INTEGER,
                established_date DATE,
                certification_status VARCHAR(100),
                environmental_compliance VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 4. Production Line
        cursor.execute("""
            CREATE TABLE production_lines (
                line_id SERIAL PRIMARY KEY,
                line_code VARCHAR(50) UNIQUE NOT NULL,
                line_name VARCHAR(200),
                line_type VARCHAR(50),
                line_category VARCHAR(50),
                plant_id INTEGER REFERENCES plants(plant_id),
                factory_id INTEGER REFERENCES factories(factory_id),
                line_manager VARCHAR(100),
                design_capacity DECIMAL(15,4),
                effective_capacity DECIMAL(15,4),
                current_capacity DECIMAL(15,4),
                capacity_utilization DECIMAL(5,2),
                line_efficiency DECIMAL(5,2),
                oee_target DECIMAL(5,2),
                current_oee DECIMAL(5,2),
                availability_target DECIMAL(5,2),
                performance_target DECIMAL(5,2),
                quality_target DECIMAL(5,2),
                cycle_time DECIMAL(8,2),
                changeover_time DECIMAL(8,2),
                setup_time DECIMAL(8,2),
                number_of_operators INTEGER,
                shift_pattern VARCHAR(50),
                operating_hours_per_day DECIMAL(6,2),
                maintenance_window VARCHAR(100),
                product_mix TEXT,
                automation_level VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 5. Department
        cursor.execute("""
            CREATE TABLE departments (
                department_id SERIAL PRIMARY KEY,
                department_code VARCHAR(20) UNIQUE NOT NULL,
                department_name VARCHAR(200) NOT NULL,
                department_description TEXT,
                parent_department_id INTEGER REFERENCES departments(department_id),
                plant_id INTEGER REFERENCES plants(plant_id),
                department_head_employee_id INTEGER, -- Will be set after employees
                cost_center VARCHAR(20),
                budget_amount DECIMAL(15,2),
                employee_count INTEGER,
                functional_area VARCHAR(100),
                location VARCHAR(100),
                establishment_date DATE,
                reporting_structure VARCHAR(100),
                performance_metrics TEXT,
                objectives TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # MASTER DATA ONTOLOGIES (no dependencies)
        
        # 6. Vendors
        cursor.execute("""
            CREATE TABLE vendors (
                vendor_id SERIAL PRIMARY KEY,
                vendor_number VARCHAR(50) UNIQUE NOT NULL,
                vendor_name VARCHAR(200) NOT NULL,
                vendor_type VARCHAR(50),
                industry_sector VARCHAR(100),
                country VARCHAR(100),
                region VARCHAR(100),
                city VARCHAR(100),
                postal_code VARCHAR(20),
                street_address TEXT,
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                website_url VARCHAR(200),
                contact_person VARCHAR(150),
                tax_number VARCHAR(50),
                currency VARCHAR(10),
                payment_terms VARCHAR(50),
                incoterms VARCHAR(20),
                vendor_category VARCHAR(50),
                credit_limit DECIMAL(15,2),
                credit_rating VARCHAR(20),
                quality_rating VARCHAR(20),
                delivery_rating VARCHAR(20),
                price_competitiveness VARCHAR(20),
                certification_status VARCHAR(50),
                preferred_vendor BOOLEAN DEFAULT FALSE,
                blocked_status BOOLEAN DEFAULT FALSE,
                last_evaluation_date DATE,
                next_evaluation_date DATE,
                contract_start_date DATE,
                contract_end_date DATE,
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 7. Customers
        cursor.execute("""
            CREATE TABLE customers (
                customer_id SERIAL PRIMARY KEY,
                customer_number VARCHAR(50) UNIQUE NOT NULL,
                customer_name VARCHAR(200) NOT NULL,
                customer_type VARCHAR(50),
                industry_sector VARCHAR(100),
                country VARCHAR(100),
                region VARCHAR(100),
                city VARCHAR(100),
                postal_code VARCHAR(20),
                street_address TEXT,
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                website_url VARCHAR(200),
                contact_person VARCHAR(150),
                tax_number VARCHAR(50),
                currency VARCHAR(10),
                payment_terms VARCHAR(50),
                credit_limit DECIMAL(15,2),
                credit_rating VARCHAR(20),
                price_group VARCHAR(20),
                discount_percentage DECIMAL(5,2),
                sales_organization VARCHAR(50),
                distribution_channel VARCHAR(50),
                customer_hierarchy VARCHAR(100),
                abc_classification VARCHAR(10),
                sales_representative VARCHAR(150),
                account_manager VARCHAR(150),
                territory VARCHAR(100),
                market_segment VARCHAR(100),
                customer_since DATE,
                last_order_date DATE,
                total_orders_ytd INTEGER,
                total_revenue_ytd DECIMAL(15,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 8. Materials
        cursor.execute("""
            CREATE TABLE materials (
                material_id SERIAL PRIMARY KEY,
                material_number VARCHAR(50) UNIQUE NOT NULL,
                material_description TEXT NOT NULL,
                material_type VARCHAR(50),
                base_unit_of_measure VARCHAR(20),
                material_group VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                created_by VARCHAR(100),
                last_modified_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_modified_by VARCHAR(100),
                status VARCHAR(20) DEFAULT 'Active',
                gross_weight DECIMAL(12,6),
                net_weight DECIMAL(12,6),
                volume DECIMAL(12,6),
                shelf_life INTEGER,
                abc_classification VARCHAR(10),
                standard_cost DECIMAL(15,4),
                moving_average_price DECIMAL(15,4),
                last_purchase_price DECIMAL(15,4),
                valuation_class VARCHAR(20),
                profit_center VARCHAR(20),
                plant_specific_material_status VARCHAR(20),
                procurement_type VARCHAR(20),
                special_procurement_type VARCHAR(20),
                lot_size VARCHAR(20),
                safety_stock DECIMAL(12,4),
                reorder_point DECIMAL(12,4),
                maximum_stock DECIMAL(12,4),
                minimum_order_quantity DECIMAL(12,4),
                rounding_value DECIMAL(12,4),
                vendor_id INTEGER REFERENCES vendors(vendor_id),
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 9. Contractors
        cursor.execute("""
            CREATE TABLE contractors (
                contractor_id SERIAL PRIMARY KEY,
                contractor_number VARCHAR(50) UNIQUE NOT NULL,
                contractor_name VARCHAR(200) NOT NULL,
                contractor_type VARCHAR(50),
                specialization VARCHAR(100),
                country VARCHAR(100),
                region VARCHAR(100),
                city VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                license_number VARCHAR(50),
                license_expiry_date DATE,
                insurance_coverage DECIMAL(15,2),
                safety_rating VARCHAR(20),
                performance_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 10. Freight Carriers
        cursor.execute("""
            CREATE TABLE freight_carriers (
                carrier_id SERIAL PRIMARY KEY,
                carrier_number VARCHAR(50) UNIQUE NOT NULL,
                carrier_name VARCHAR(200) NOT NULL,
                carrier_type VARCHAR(50),
                service_area VARCHAR(200),
                transportation_modes VARCHAR(100),
                country VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                website_url VARCHAR(200),
                tracking_system_url VARCHAR(200),
                performance_rating VARCHAR(20),
                cost_rating VARCHAR(20),
                reliability_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 11. Banks
        cursor.execute("""
            CREATE TABLE banks (
                bank_id SERIAL PRIMARY KEY,
                bank_code VARCHAR(50) UNIQUE NOT NULL,
                bank_name VARCHAR(200) NOT NULL,
                bank_type VARCHAR(50),
                swift_code VARCHAR(20),
                routing_number VARCHAR(20),
                country VARCHAR(100),
                city VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                relationship_manager VARCHAR(150),
                credit_limit DECIMAL(15,2),
                interest_rate DECIMAL(5,4),
                service_charges DECIMAL(10,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 12. Insurance Companies
        cursor.execute("""
            CREATE TABLE insurance_companies (
                insurance_id SERIAL PRIMARY KEY,
                insurance_company_code VARCHAR(50) UNIQUE NOT NULL,
                company_name VARCHAR(200) NOT NULL,
                insurance_type VARCHAR(50),
                coverage_areas VARCHAR(200),
                policy_types VARCHAR(200),
                country VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                claims_contact VARCHAR(150),
                premium_rates DECIMAL(8,4),
                deductible_amounts DECIMAL(12,2),
                coverage_limits DECIMAL(15,2),
                service_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 13. Government Agencies
        cursor.execute("""
            CREATE TABLE government_agencies (
                agency_id SERIAL PRIMARY KEY,
                agency_code VARCHAR(50) UNIQUE NOT NULL,
                agency_name VARCHAR(200) NOT NULL,
                agency_type VARCHAR(50),
                jurisdiction VARCHAR(100),
                regulatory_authority VARCHAR(200),
                country VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                website_url VARCHAR(200),
                licensing_authority BOOLEAN DEFAULT FALSE,
                inspection_authority BOOLEAN DEFAULT FALSE,
                enforcement_authority BOOLEAN DEFAULT FALSE,
                compliance_requirements TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 14. Certification Bodies
        cursor.execute("""
            CREATE TABLE certification_bodies (
                certification_id SERIAL PRIMARY KEY,
                certification_code VARCHAR(50) UNIQUE NOT NULL,
                organization_name VARCHAR(200) NOT NULL,
                certification_type VARCHAR(50),
                accreditation_body VARCHAR(150),
                standards_covered VARCHAR(200),
                country VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                website_url VARCHAR(200),
                validity_period INTEGER,
                renewal_requirements TEXT,
                audit_frequency VARCHAR(50),
                certification_cost DECIMAL(12,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 15. Testing Laboratories
        cursor.execute("""
            CREATE TABLE testing_laboratories (
                laboratory_id SERIAL PRIMARY KEY,
                laboratory_code VARCHAR(50) UNIQUE NOT NULL,
                laboratory_name VARCHAR(200) NOT NULL,
                laboratory_type VARCHAR(50),
                accreditation_status VARCHAR(50),
                testing_capabilities VARCHAR(200),
                country VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                website_url VARCHAR(200),
                turnaround_time INTEGER,
                testing_standards VARCHAR(200),
                equipment_list TEXT,
                quality_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 16. Technology Partners
        cursor.execute("""
            CREATE TABLE technology_partners (
                partner_id SERIAL PRIMARY KEY,
                partner_code VARCHAR(50) UNIQUE NOT NULL,
                company_name VARCHAR(200) NOT NULL,
                partnership_type VARCHAR(50),
                technology_focus VARCHAR(100),
                expertise_areas VARCHAR(200),
                country VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                website_url VARCHAR(200),
                partnership_start_date DATE,
                partnership_end_date DATE,
                support_level VARCHAR(50),
                innovation_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 17. Utility Providers
        cursor.execute("""
            CREATE TABLE utility_providers (
                utility_id SERIAL PRIMARY KEY,
                utility_code VARCHAR(50) UNIQUE NOT NULL,
                provider_name VARCHAR(200) NOT NULL,
                utility_type VARCHAR(50),
                service_area VARCHAR(200),
                supply_capacity DECIMAL(15,4),
                country VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                emergency_contact VARCHAR(150),
                billing_cycle VARCHAR(20),
                rate_structure VARCHAR(100),
                reliability_rating VARCHAR(20),
                sustainability_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 18. Environmental Services
        cursor.execute("""
            CREATE TABLE environmental_services (
                service_id SERIAL PRIMARY KEY,
                service_code VARCHAR(50) UNIQUE NOT NULL,
                company_name VARCHAR(200) NOT NULL,
                service_type VARCHAR(50),
                environmental_focus VARCHAR(100),
                compliance_expertise VARCHAR(200),
                country VARCHAR(100),
                contact_person VARCHAR(150),
                phone_number VARCHAR(50),
                email_address VARCHAR(150),
                website_url VARCHAR(200),
                certification_status VARCHAR(50),
                monitoring_capabilities VARCHAR(200),
                reporting_frequency VARCHAR(50),
                performance_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # EMPLOYEE AND ROLE TABLES
        
        # 19. Employees (base table for all roles)
        cursor.execute("""
            CREATE TABLE employees (
                employee_id SERIAL PRIMARY KEY,
                employee_number VARCHAR(50) UNIQUE NOT NULL,
                first_name VARCHAR(100),
                last_name VARCHAR(100),
                full_name VARCHAR(200),
                email_address VARCHAR(150),
                phone_number VARCHAR(50),
                hire_date DATE,
                termination_date DATE,
                employment_status VARCHAR(50),
                job_title VARCHAR(150),
                department_id INTEGER REFERENCES departments(department_id),
                manager_employee_id INTEGER REFERENCES employees(employee_id),
                plant_id INTEGER REFERENCES plants(plant_id),
                work_location VARCHAR(100),
                salary_amount DECIMAL(12,2),
                hourly_rate DECIMAL(8,2),
                overtime_eligible BOOLEAN DEFAULT TRUE,
                role_type VARCHAR(50),
                role_level VARCHAR(20),
                security_clearance VARCHAR(20),
                skills TEXT,
                certifications TEXT,
                performance_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # Now update department head reference
        cursor.execute("""
            ALTER TABLE departments 
            ADD CONSTRAINT fk_department_head 
            FOREIGN KEY (department_head_employee_id) 
            REFERENCES employees(employee_id)
        """)
        
        # 20-46. Role Profile Tables (27 role ontologies)
        
        # CEO Profile
        cursor.execute("""
            CREATE TABLE ceo_profiles (
                ceo_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                corporation_id INTEGER REFERENCES corporations(corporation_id),
                appointment_date DATE,
                board_approval_date DATE,
                previous_experience TEXT,
                education_background TEXT,
                strategic_vision TEXT,
                leadership_style VARCHAR(100),
                shareholder_relations VARCHAR(100),
                public_speaking_engagements INTEGER,
                media_coverage_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # COO Profile
        cursor.execute("""
            CREATE TABLE coo_profiles (
                coo_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                operational_scope TEXT,
                direct_reports INTEGER,
                operational_metrics TEXT,
                process_improvement_initiatives TEXT,
                supply_chain_responsibility BOOLEAN,
                manufacturing_oversight BOOLEAN,
                quality_systems_oversight BOOLEAN,
                operational_efficiency_rating VARCHAR(20),
                cost_management_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # CFO Profile
        cursor.execute("""
            CREATE TABLE cfo_profiles (
                cfo_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                financial_reporting_responsibility BOOLEAN DEFAULT TRUE,
                treasury_management BOOLEAN DEFAULT TRUE,
                investor_relations BOOLEAN DEFAULT TRUE,
                risk_management_oversight BOOLEAN DEFAULT TRUE,
                budgeting_process_ownership BOOLEAN DEFAULT TRUE,
                financial_planning_horizon INTEGER,
                regulatory_compliance_oversight BOOLEAN DEFAULT TRUE,
                audit_committee_interaction BOOLEAN DEFAULT TRUE,
                capital_structure_decisions BOOLEAN DEFAULT TRUE,
                financial_performance_metrics TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Plant Manager Profile
        cursor.execute("""
            CREATE TABLE plant_manager_profiles (
                plant_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                plant_id INTEGER REFERENCES plants(plant_id),
                production_responsibility BOOLEAN DEFAULT TRUE,
                safety_oversight BOOLEAN DEFAULT TRUE,
                quality_accountability BOOLEAN DEFAULT TRUE,
                cost_management BOOLEAN DEFAULT TRUE,
                environmental_compliance BOOLEAN DEFAULT TRUE,
                employee_development BOOLEAN DEFAULT TRUE,
                capital_project_management BOOLEAN DEFAULT TRUE,
                supplier_relationship_management BOOLEAN DEFAULT TRUE,
                continuous_improvement_initiatives BOOLEAN DEFAULT TRUE,
                performance_targets TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Continue with all other role profiles...
        role_tables = [
            ('operations_manager_profiles', """
                operations_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                operational_scope VARCHAR(200),
                production_planning BOOLEAN DEFAULT TRUE,
                resource_allocation BOOLEAN DEFAULT TRUE,
                process_optimization BOOLEAN DEFAULT TRUE,
                workflow_management BOOLEAN DEFAULT TRUE,
                performance_monitoring BOOLEAN DEFAULT TRUE,
                team_coordination BOOLEAN DEFAULT TRUE,
                problem_solving_responsibility BOOLEAN DEFAULT TRUE,
                efficiency_improvement BOOLEAN DEFAULT TRUE,
                operational_kpis TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('production_supervisor_profiles', """
                supervisor_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                production_line_assignment VARCHAR(50),
                shift_responsibility VARCHAR(20),
                team_size INTEGER,
                safety_enforcement BOOLEAN DEFAULT TRUE,
                quality_control_oversight BOOLEAN DEFAULT TRUE,
                productivity_monitoring BOOLEAN DEFAULT TRUE,
                equipment_maintenance_coordination BOOLEAN DEFAULT TRUE,
                training_delivery BOOLEAN DEFAULT TRUE,
                disciplinary_authority BOOLEAN DEFAULT TRUE,
                performance_evaluation_responsibility BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('quality_manager_profiles', """
                quality_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                quality_system_ownership BOOLEAN DEFAULT TRUE,
                iso_certification_responsibility BOOLEAN DEFAULT TRUE,
                audit_management BOOLEAN DEFAULT TRUE,
                supplier_quality_oversight BOOLEAN DEFAULT TRUE,
                customer_complaint_management BOOLEAN DEFAULT TRUE,
                continuous_improvement_leadership BOOLEAN DEFAULT TRUE,
                quality_training_coordination BOOLEAN DEFAULT TRUE,
                quality_metrics_reporting BOOLEAN DEFAULT TRUE,
                regulatory_compliance_assurance BOOLEAN DEFAULT TRUE,
                quality_cost_management BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('quality_inspector_profiles', """
                inspector_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                inspection_area VARCHAR(100),
                inspection_techniques TEXT,
                measurement_equipment_authorization TEXT,
                sampling_plan_execution BOOLEAN DEFAULT TRUE,
                defect_identification_expertise TEXT,
                documentation_responsibility BOOLEAN DEFAULT TRUE,
                calibration_verification BOOLEAN DEFAULT TRUE,
                statistical_analysis_capability BOOLEAN DEFAULT TRUE,
                supplier_audit_participation BOOLEAN DEFAULT TRUE,
                certification_status VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('process_engineer_profiles', """
                process_engineer_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                process_ownership TEXT,
                process_optimization_responsibility BOOLEAN DEFAULT TRUE,
                technical_documentation_maintenance BOOLEAN DEFAULT TRUE,
                process_validation BOOLEAN DEFAULT TRUE,
                equipment_specification BOOLEAN DEFAULT TRUE,
                troubleshooting_expertise TEXT,
                cost_reduction_initiatives BOOLEAN DEFAULT TRUE,
                safety_analysis_capability BOOLEAN DEFAULT TRUE,
                environmental_impact_assessment BOOLEAN DEFAULT TRUE,
                innovation_project_leadership BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('industrial_engineer_profiles', """
                industrial_engineer_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                time_study_expertise BOOLEAN DEFAULT TRUE,
                layout_design_capability BOOLEAN DEFAULT TRUE,
                ergonomic_assessment BOOLEAN DEFAULT TRUE,
                workflow_analysis BOOLEAN DEFAULT TRUE,
                capacity_planning BOOLEAN DEFAULT TRUE,
                automation_evaluation BOOLEAN DEFAULT TRUE,
                cost_analysis_expertise BOOLEAN DEFAULT TRUE,
                productivity_improvement BOOLEAN DEFAULT TRUE,
                simulation_modeling BOOLEAN DEFAULT TRUE,
                lean_manufacturing_implementation BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('maintenance_manager_profiles', """
                maintenance_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                maintenance_strategy_development BOOLEAN DEFAULT TRUE,
                preventive_maintenance_scheduling BOOLEAN DEFAULT TRUE,
                maintenance_budget_management BOOLEAN DEFAULT TRUE,
                reliability_improvement BOOLEAN DEFAULT TRUE,
                maintenance_team_supervision BOOLEAN DEFAULT TRUE,
                spare_parts_management BOOLEAN DEFAULT TRUE,
                contractor_management BOOLEAN DEFAULT TRUE,
                maintenance_kpi_tracking BOOLEAN DEFAULT TRUE,
                safety_program_implementation BOOLEAN DEFAULT TRUE,
                predictive_maintenance_implementation BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('maintenance_technician_profiles', """
                technician_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                technical_specialization VARCHAR(100),
                equipment_expertise TEXT,
                troubleshooting_skills TEXT,
                repair_capabilities TEXT,
                preventive_maintenance_execution BOOLEAN DEFAULT TRUE,
                safety_procedure_compliance BOOLEAN DEFAULT TRUE,
                documentation_accuracy BOOLEAN DEFAULT TRUE,
                tool_and_equipment_management BOOLEAN DEFAULT TRUE,
                emergency_response_capability BOOLEAN DEFAULT TRUE,
                continuous_learning_commitment BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('machine_operator_profiles', """
                operator_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                machine_certification TEXT,
                shift_pattern VARCHAR(20),
                productivity_rating VARCHAR(20),
                safety_record VARCHAR(20),
                quality_performance VARCHAR(20),
                cross_training_status TEXT,
                equipment_care_responsibility BOOLEAN DEFAULT TRUE,
                production_reporting_accuracy BOOLEAN DEFAULT TRUE,
                teamwork_rating VARCHAR(20),
                attendance_record VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('production_worker_profiles', """
                worker_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                work_station VARCHAR(100),
                skill_level VARCHAR(20),
                productivity_metrics TEXT,
                quality_metrics TEXT,
                safety_training_current BOOLEAN DEFAULT TRUE,
                overtime_availability BOOLEAN DEFAULT TRUE,
                cross_functional_capability TEXT,
                improvement_suggestions INTEGER DEFAULT 0,
                recognition_awards INTEGER DEFAULT 0,
                training_completed TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('warehouse_manager_profiles', """
                warehouse_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                warehouse_responsibility VARCHAR(200),
                inventory_accuracy_target DECIMAL(5,2),
                space_utilization_target DECIMAL(5,2),
                order_fulfillment_target DECIMAL(5,2),
                safety_management BOOLEAN DEFAULT TRUE,
                team_leadership BOOLEAN DEFAULT TRUE,
                technology_implementation BOOLEAN DEFAULT TRUE,
                cost_control_responsibility BOOLEAN DEFAULT TRUE,
                vendor_management BOOLEAN DEFAULT TRUE,
                compliance_oversight BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('logistics_coordinator_profiles', """
                coordinator_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                coordination_scope VARCHAR(200),
                transportation_planning BOOLEAN DEFAULT TRUE,
                route_optimization BOOLEAN DEFAULT TRUE,
                carrier_management BOOLEAN DEFAULT TRUE,
                documentation_management BOOLEAN DEFAULT TRUE,
                customs_clearance_knowledge BOOLEAN DEFAULT TRUE,
                tracking_and_tracing BOOLEAN DEFAULT TRUE,
                cost_analysis BOOLEAN DEFAULT TRUE,
                service_level_monitoring BOOLEAN DEFAULT TRUE,
                emergency_response_planning BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('purchasing_manager_profiles', """
                purchasing_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                category_responsibility VARCHAR(200),
                budget_authority DECIMAL(15,2),
                supplier_relationship_management BOOLEAN DEFAULT TRUE,
                contract_negotiation BOOLEAN DEFAULT TRUE,
                cost_reduction_targets DECIMAL(5,2),
                quality_assurance_involvement BOOLEAN DEFAULT TRUE,
                strategic_sourcing BOOLEAN DEFAULT TRUE,
                risk_management BOOLEAN DEFAULT TRUE,
                sustainability_initiatives BOOLEAN DEFAULT TRUE,
                team_management BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('procurement_specialist_profiles', """
                specialist_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                specialization_area VARCHAR(100),
                purchase_order_authority DECIMAL(12,2),
                vendor_evaluation BOOLEAN DEFAULT TRUE,
                rfq_management BOOLEAN DEFAULT TRUE,
                price_analysis BOOLEAN DEFAULT TRUE,
                contract_administration BOOLEAN DEFAULT TRUE,
                expediting_responsibility BOOLEAN DEFAULT TRUE,
                quality_verification BOOLEAN DEFAULT TRUE,
                compliance_monitoring BOOLEAN DEFAULT TRUE,
                reporting_requirements TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('hr_manager_profiles', """
                hr_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                hr_scope VARCHAR(200),
                employee_relations BOOLEAN DEFAULT TRUE,
                talent_acquisition BOOLEAN DEFAULT TRUE,
                compensation_benefits BOOLEAN DEFAULT TRUE,
                performance_management BOOLEAN DEFAULT TRUE,
                training_development BOOLEAN DEFAULT TRUE,
                policy_development BOOLEAN DEFAULT TRUE,
                compliance_management BOOLEAN DEFAULT TRUE,
                organizational_development BOOLEAN DEFAULT TRUE,
                hr_metrics_reporting BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('hr_specialist_profiles', """
                hr_specialist_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                specialization VARCHAR(100),
                recruitment_processing BOOLEAN DEFAULT TRUE,
                onboarding_coordination BOOLEAN DEFAULT TRUE,
                benefits_administration BOOLEAN DEFAULT TRUE,
                payroll_support BOOLEAN DEFAULT TRUE,
                employee_records_management BOOLEAN DEFAULT TRUE,
                training_coordination BOOLEAN DEFAULT TRUE,
                hr_reporting BOOLEAN DEFAULT TRUE,
                employee_assistance BOOLEAN DEFAULT TRUE,
                policy_communication BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('finance_manager_profiles', """
                finance_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                financial_scope VARCHAR(200),
                budgeting_responsibility BOOLEAN DEFAULT TRUE,
                financial_analysis BOOLEAN DEFAULT TRUE,
                reporting_responsibility BOOLEAN DEFAULT TRUE,
                cost_management BOOLEAN DEFAULT TRUE,
                cash_flow_management BOOLEAN DEFAULT TRUE,
                audit_coordination BOOLEAN DEFAULT TRUE,
                tax_compliance BOOLEAN DEFAULT TRUE,
                investment_analysis BOOLEAN DEFAULT TRUE,
                team_leadership BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('controller_profiles', """
                controller_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                accounting_oversight BOOLEAN DEFAULT TRUE,
                financial_reporting BOOLEAN DEFAULT TRUE,
                internal_controls BOOLEAN DEFAULT TRUE,
                compliance_assurance BOOLEAN DEFAULT TRUE,
                audit_management BOOLEAN DEFAULT TRUE,
                cost_accounting BOOLEAN DEFAULT TRUE,
                budget_oversight BOOLEAN DEFAULT TRUE,
                financial_systems BOOLEAN DEFAULT TRUE,
                sox_compliance BOOLEAN DEFAULT TRUE,
                team_management BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('sales_manager_profiles', """
                sales_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                sales_territory VARCHAR(200),
                revenue_target DECIMAL(15,2),
                customer_portfolio TEXT,
                team_size INTEGER,
                new_business_development BOOLEAN DEFAULT TRUE,
                account_management BOOLEAN DEFAULT TRUE,
                pricing_authority DECIMAL(5,2),
                forecasting_responsibility BOOLEAN DEFAULT TRUE,
                customer_relationship_management BOOLEAN DEFAULT TRUE,
                sales_strategy_development BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('sales_representative_profiles', """
                representative_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                territory_assignment VARCHAR(200),
                sales_quota DECIMAL(12,2),
                product_specialization VARCHAR(200),
                customer_accounts INTEGER,
                prospecting_activity BOOLEAN DEFAULT TRUE,
                proposal_development BOOLEAN DEFAULT TRUE,
                negotiation_skills VARCHAR(20),
                crm_utilization BOOLEAN DEFAULT TRUE,
                sales_reporting BOOLEAN DEFAULT TRUE,
                customer_satisfaction_focus BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('customer_service_rep_profiles', """
                service_rep_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                service_channel VARCHAR(50),
                customer_interaction_types VARCHAR(200),
                average_handle_time INTEGER,
                first_call_resolution_rate DECIMAL(5,2),
                customer_satisfaction_score DECIMAL(5,2),
                product_knowledge_level VARCHAR(20),
                system_proficiency VARCHAR(20),
                language_skills VARCHAR(200),
                escalation_handling BOOLEAN DEFAULT TRUE,
                quality_score DECIMAL(5,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('it_manager_profiles', """
                it_manager_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                it_scope VARCHAR(200),
                infrastructure_management BOOLEAN DEFAULT TRUE,
                application_management BOOLEAN DEFAULT TRUE,
                security_management BOOLEAN DEFAULT TRUE,
                project_management BOOLEAN DEFAULT TRUE,
                vendor_management BOOLEAN DEFAULT TRUE,
                budget_responsibility DECIMAL(12,2),
                team_leadership BOOLEAN DEFAULT TRUE,
                strategic_planning BOOLEAN DEFAULT TRUE,
                compliance_oversight BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """),
            ('it_support_specialist_profiles', """
                support_specialist_id SERIAL PRIMARY KEY,
                employee_id INTEGER UNIQUE NOT NULL REFERENCES employees(employee_id),
                support_level VARCHAR(20),
                technical_expertise VARCHAR(200),
                ticket_resolution_rate DECIMAL(5,2),
                average_resolution_time INTEGER,
                customer_satisfaction_rating DECIMAL(5,2),
                certifications_held TEXT,
                system_administration BOOLEAN DEFAULT TRUE,
                hardware_support BOOLEAN DEFAULT TRUE,
                software_support BOOLEAN DEFAULT TRUE,
                documentation_skills BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            """)
        ]
        
        for table_name, table_definition in role_tables:
            cursor.execute(f"CREATE TABLE {table_name} ({table_definition})")
        
        # ORGANIZATIONAL ONTOLOGIES
        
        # 47. Business Units
        cursor.execute("""
            CREATE TABLE business_units (
                business_unit_id SERIAL PRIMARY KEY,
                business_unit_code VARCHAR(20) UNIQUE NOT NULL,
                business_unit_name VARCHAR(200) NOT NULL,
                business_unit_description TEXT,
                parent_business_unit_id INTEGER REFERENCES business_units(business_unit_id),
                corporation_id INTEGER REFERENCES corporations(corporation_id),
                business_unit_type VARCHAR(50),
                profit_center VARCHAR(20),
                cost_center VARCHAR(20),
                budget_responsible_person VARCHAR(100),
                business_unit_manager VARCHAR(100),
                start_date DATE,
                end_date DATE,
                functional_area VARCHAR(100),
                geographical_coverage VARCHAR(200),
                currency VARCHAR(10),
                revenue_target DECIMAL(15,2),
                cost_budget DECIMAL(15,2),
                headcount_budget INTEGER,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 48. Legal Entities
        cursor.execute("""
            CREATE TABLE legal_entities (
                legal_entity_id SERIAL PRIMARY KEY,
                entity_code VARCHAR(20) UNIQUE NOT NULL,
                entity_name VARCHAR(200) NOT NULL,
                entity_type VARCHAR(50),
                corporation_id INTEGER REFERENCES corporations(corporation_id),
                incorporation_date DATE,
                jurisdiction VARCHAR(100),
                tax_identification_number VARCHAR(50),
                registered_address TEXT,
                business_registration_number VARCHAR(50),
                legal_representative VARCHAR(150),
                authorized_signatory VARCHAR(150),
                capital_structure DECIMAL(15,2),
                shareholding_structure TEXT,
                regulatory_reporting_requirements TEXT,
                compliance_status VARCHAR(50),
                bank_accounts TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 49. Cost Centers
        cursor.execute("""
            CREATE TABLE cost_centers (
                cost_center_id SERIAL PRIMARY KEY,
                cost_center_code VARCHAR(20) UNIQUE NOT NULL,
                cost_center_name VARCHAR(200) NOT NULL,
                cost_center_type VARCHAR(50),
                department_id INTEGER REFERENCES departments(department_id),
                responsible_person VARCHAR(100),
                budget_amount DECIMAL(15,2),
                actual_amount DECIMAL(15,2),
                variance_amount DECIMAL(15,2),
                currency VARCHAR(10),
                fiscal_year INTEGER,
                status VARCHAR(20),
                hierarchy_level INTEGER,
                parent_cost_center_id INTEGER REFERENCES cost_centers(cost_center_id),
                allocation_basis VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # FINANCIAL ONTOLOGIES
        
        # 50. Chart of Accounts (GL Accounts)
        cursor.execute("""
            CREATE TABLE gl_accounts (
                account_id SERIAL PRIMARY KEY,
                account_number VARCHAR(20) UNIQUE NOT NULL,
                account_name VARCHAR(200) NOT NULL,
                account_type VARCHAR(50),
                account_category VARCHAR(50),
                parent_account_id INTEGER REFERENCES gl_accounts(account_id),
                hierarchy_level INTEGER,
                normal_balance VARCHAR(10),
                currency VARCHAR(10),
                tax_category VARCHAR(50),
                financial_statement VARCHAR(50),
                cost_center_required BOOLEAN DEFAULT FALSE,
                project_required BOOLEAN DEFAULT FALSE,
                reconciliation_required BOOLEAN DEFAULT FALSE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 51. Cost Elements
        cursor.execute("""
            CREATE TABLE cost_elements (
                cost_element_id SERIAL PRIMARY KEY,
                cost_element_code VARCHAR(20) UNIQUE NOT NULL,
                cost_element_name VARCHAR(200) NOT NULL,
                cost_element_type VARCHAR(50),
                cost_category VARCHAR(50),
                unit_of_measure VARCHAR(20),
                standard_rate DECIMAL(15,4),
                actual_rate DECIMAL(15,4),
                variance_allowed DECIMAL(5,2),
                allocation_method VARCHAR(50),
                planning_level VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 52. Profit Centers
        cursor.execute("""
            CREATE TABLE profit_centers (
                profit_center_id SERIAL PRIMARY KEY,
                profit_center_code VARCHAR(20) UNIQUE NOT NULL,
                profit_center_name VARCHAR(200) NOT NULL,
                business_unit_id INTEGER REFERENCES business_units(business_unit_id),
                responsible_person VARCHAR(100),
                revenue_target DECIMAL(15,2),
                profit_target DECIMAL(15,2),
                cost_budget DECIMAL(15,2),
                currency VARCHAR(10),
                segment VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # TRANSACTIONAL ONTOLOGIES
        
        # 53. Purchase Contracts
        cursor.execute("""
            CREATE TABLE purchase_contracts (
                contract_id SERIAL PRIMARY KEY,
                contract_number VARCHAR(50) UNIQUE NOT NULL,
                contract_type VARCHAR(50),
                vendor_id INTEGER REFERENCES vendors(vendor_id),
                contract_value DECIMAL(15,2),
                contract_start_date DATE,
                contract_end_date DATE,
                payment_terms VARCHAR(100),
                delivery_terms VARCHAR(100),
                quality_specifications TEXT,
                penalty_clauses TEXT,
                termination_conditions TEXT,
                renewal_options TEXT,
                performance_guarantees TEXT,
                dispute_resolution TEXT,
                approval_status VARCHAR(30),
                approved_by VARCHAR(100),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 54. Sales Contracts
        cursor.execute("""
            CREATE TABLE sales_contracts (
                contract_id SERIAL PRIMARY KEY,
                contract_number VARCHAR(50) UNIQUE NOT NULL,
                contract_type VARCHAR(50),
                customer_id INTEGER REFERENCES customers(customer_id),
                contract_value DECIMAL(15,2),
                contract_start_date DATE,
                contract_end_date DATE,
                payment_terms VARCHAR(100),
                delivery_terms VARCHAR(100),
                service_level_agreements TEXT,
                performance_incentives TEXT,
                penalty_clauses TEXT,
                termination_conditions TEXT,
                renewal_options TEXT,
                warranty_provisions TEXT,
                approval_status VARCHAR(30),
                approved_by VARCHAR(100),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 55. Service Contracts
        cursor.execute("""
            CREATE TABLE service_contracts (
                contract_id SERIAL PRIMARY KEY,
                contract_number VARCHAR(50) UNIQUE NOT NULL,
                service_type VARCHAR(50),
                service_provider_id INTEGER REFERENCES vendors(vendor_id),
                contract_value DECIMAL(15,2),
                contract_start_date DATE,
                contract_end_date DATE,
                service_scope TEXT,
                performance_metrics TEXT,
                response_time_requirements VARCHAR(100),
                availability_requirements VARCHAR(100),
                maintenance_schedules TEXT,
                escalation_procedures TEXT,
                billing_arrangements TEXT,
                quality_standards TEXT,
                approval_status VARCHAR(30),
                approved_by VARCHAR(100),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 56. Projects
        cursor.execute("""
            CREATE TABLE projects (
                project_id SERIAL PRIMARY KEY,
                project_code VARCHAR(50) UNIQUE NOT NULL,
                project_name VARCHAR(200) NOT NULL,
                project_type VARCHAR(50),
                project_status VARCHAR(30),
                project_manager_id INTEGER REFERENCES employees(employee_id),
                department_id INTEGER REFERENCES departments(department_id),
                start_date DATE,
                planned_end_date DATE,
                actual_end_date DATE,
                budget_allocated DECIMAL(15,2),
                budget_consumed DECIMAL(15,2),
                project_scope TEXT,
                deliverables TEXT,
                milestones TEXT,
                risk_assessment TEXT,
                stakeholders TEXT,
                approval_status VARCHAR(30),
                approved_by VARCHAR(100),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 57. Purchase Order Header
        cursor.execute("""
            CREATE TABLE purchase_order_header (
                po_header_id SERIAL PRIMARY KEY,
                po_number VARCHAR(50) UNIQUE NOT NULL,
                po_type VARCHAR(30),
                vendor_id INTEGER REFERENCES vendors(vendor_id),
                po_date DATE,
                delivery_date DATE,
                payment_terms VARCHAR(50),
                currency VARCHAR(10),
                exchange_rate DECIMAL(10,6),
                total_amount DECIMAL(15,2),
                tax_amount DECIMAL(15,2),
                freight_amount DECIMAL(15,2),
                discount_amount DECIMAL(15,2),
                net_amount DECIMAL(15,2),
                approval_status VARCHAR(30),
                approved_by VARCHAR(100),
                ship_to_address TEXT,
                bill_to_address TEXT,
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 58. Purchase Order Line
        cursor.execute("""
            CREATE TABLE purchase_order_line (
                po_line_id SERIAL PRIMARY KEY,
                po_header_id INTEGER REFERENCES purchase_order_header(po_header_id),
                line_number INTEGER,
                material_id INTEGER REFERENCES materials(material_id),
                quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                unit_price DECIMAL(15,4),
                line_amount DECIMAL(15,2),
                tax_amount DECIMAL(15,2),
                delivery_date DATE,
                cost_center_id INTEGER REFERENCES cost_centers(cost_center_id),
                gl_account_id INTEGER REFERENCES gl_accounts(account_id),
                project_id INTEGER REFERENCES projects(project_id),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 59. Sales Order Header
        cursor.execute("""
            CREATE TABLE sales_order_header (
                so_header_id SERIAL PRIMARY KEY,
                so_number VARCHAR(50) UNIQUE NOT NULL,
                so_type VARCHAR(30),
                customer_id INTEGER REFERENCES customers(customer_id),
                so_date DATE,
                requested_delivery_date DATE,
                promised_delivery_date DATE,
                payment_terms VARCHAR(50),
                currency VARCHAR(10),
                exchange_rate DECIMAL(10,6),
                total_amount DECIMAL(15,2),
                tax_amount DECIMAL(15,2),
                freight_amount DECIMAL(15,2),
                discount_amount DECIMAL(15,2),
                net_amount DECIMAL(15,2),
                order_status VARCHAR(30),
                ship_to_address TEXT,
                bill_to_address TEXT,
                sales_rep_id INTEGER REFERENCES employees(employee_id),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 60. Sales Order Line
        cursor.execute("""
            CREATE TABLE sales_order_line (
                so_line_id SERIAL PRIMARY KEY,
                so_header_id INTEGER REFERENCES sales_order_header(so_header_id),
                line_number INTEGER,
                material_id INTEGER REFERENCES materials(material_id),
                quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                unit_price DECIMAL(15,4),
                line_amount DECIMAL(15,2),
                tax_amount DECIMAL(15,2),
                discount_percentage DECIMAL(5,2),
                delivery_date DATE,
                line_status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 61. Invoice Header
        cursor.execute("""
            CREATE TABLE invoice_header (
                invoice_id SERIAL PRIMARY KEY,
                invoice_number VARCHAR(50) UNIQUE NOT NULL,
                invoice_type VARCHAR(30),
                vendor_id INTEGER REFERENCES vendors(vendor_id),
                customer_id INTEGER REFERENCES customers(customer_id),
                invoice_date DATE,
                due_date DATE,
                payment_terms VARCHAR(50),
                currency VARCHAR(10),
                exchange_rate DECIMAL(10,6),
                total_amount DECIMAL(15,2),
                tax_amount DECIMAL(15,2),
                freight_amount DECIMAL(15,2),
                discount_amount DECIMAL(15,2),
                net_amount DECIMAL(15,2),
                payment_status VARCHAR(30),
                po_reference VARCHAR(50),
                so_reference VARCHAR(50),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 62. Invoice Line
        cursor.execute("""
            CREATE TABLE invoice_line (
                invoice_line_id SERIAL PRIMARY KEY,
                invoice_id INTEGER REFERENCES invoice_header(invoice_id),
                line_number INTEGER,
                material_id INTEGER REFERENCES materials(material_id),
                quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                unit_price DECIMAL(15,4),
                line_amount DECIMAL(15,2),
                tax_amount DECIMAL(15,2),
                gl_account_id INTEGER REFERENCES gl_accounts(account_id),
                cost_center_id INTEGER REFERENCES cost_centers(cost_center_id),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 63. Payment Records
        cursor.execute("""
            CREATE TABLE payment_records (
                payment_id SERIAL PRIMARY KEY,
                payment_number VARCHAR(50) UNIQUE NOT NULL,
                payment_type VARCHAR(50),
                payment_method VARCHAR(50),
                vendor_id INTEGER REFERENCES vendors(vendor_id),
                customer_id INTEGER REFERENCES customers(customer_id),
                invoice_id INTEGER REFERENCES invoice_header(invoice_id),
                payment_amount DECIMAL(15,2),
                payment_date DATE,
                due_date DATE,
                currency VARCHAR(10),
                exchange_rate DECIMAL(10,6),
                bank_account VARCHAR(50),
                reference_number VARCHAR(50),
                payment_status VARCHAR(30),
                cleared_date DATE,
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 64. Shipment Headers
        cursor.execute("""
            CREATE TABLE shipment_headers (
                shipment_id SERIAL PRIMARY KEY,
                shipment_number VARCHAR(50) UNIQUE NOT NULL,
                shipment_type VARCHAR(50),
                carrier_id INTEGER REFERENCES freight_carriers(carrier_id),
                tracking_number VARCHAR(100),
                ship_date DATE,
                expected_delivery_date DATE,
                actual_delivery_date DATE,
                origin_location VARCHAR(200),
                destination_location VARCHAR(200),
                shipping_cost DECIMAL(12,2),
                insurance_value DECIMAL(15,2),
                shipment_status VARCHAR(30),
                special_instructions TEXT,
                proof_of_delivery VARCHAR(100),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 65. Shipment Lines
        cursor.execute("""
            CREATE TABLE shipment_lines (
                shipment_line_id SERIAL PRIMARY KEY,
                shipment_id INTEGER REFERENCES shipment_headers(shipment_id),
                line_number INTEGER,
                so_reference VARCHAR(50),
                po_reference VARCHAR(50),
                material_id INTEGER REFERENCES materials(material_id),
                quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                weight DECIMAL(12,4),
                volume DECIMAL(12,4),
                packaging_type VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 66. Permits and Licenses
        cursor.execute("""
            CREATE TABLE permits_licenses (
                permit_id SERIAL PRIMARY KEY,
                permit_number VARCHAR(50) UNIQUE NOT NULL,
                permit_type VARCHAR(50),
                issuing_authority VARCHAR(200),
                permit_description TEXT,
                issue_date DATE,
                expiry_date DATE,
                renewal_date DATE,
                permit_status VARCHAR(30),
                compliance_requirements TEXT,
                inspection_requirements TEXT,
                fees_paid DECIMAL(12,2),
                responsible_person VARCHAR(100),
                documentation_location VARCHAR(200),
                renewal_process TEXT,
                plant_id INTEGER REFERENCES plants(plant_id),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 67. Audit Records
        cursor.execute("""
            CREATE TABLE audit_records (
                audit_id SERIAL PRIMARY KEY,
                audit_number VARCHAR(50) UNIQUE NOT NULL,
                audit_type VARCHAR(50),
                audit_scope TEXT,
                auditor_name VARCHAR(150),
                audit_date DATE,
                audit_duration INTEGER,
                findings TEXT,
                recommendations TEXT,
                corrective_actions TEXT,
                audit_rating VARCHAR(20),
                compliance_status VARCHAR(30),
                follow_up_required BOOLEAN DEFAULT FALSE,
                follow_up_date DATE,
                audit_report_location VARCHAR(200),
                department_id INTEGER REFERENCES departments(department_id),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 68. Calibration Records
        cursor.execute("""
            CREATE TABLE calibration_records (
                calibration_id SERIAL PRIMARY KEY,
                calibration_number VARCHAR(50) UNIQUE NOT NULL,
                equipment_id VARCHAR(50),
                equipment_name VARCHAR(200),
                calibration_date DATE,
                next_calibration_date DATE,
                calibration_method VARCHAR(100),
                calibration_standard VARCHAR(100),
                calibration_technician VARCHAR(150),
                calibration_results TEXT,
                accuracy_achieved DECIMAL(8,6),
                tolerance_met BOOLEAN DEFAULT TRUE,
                certificate_number VARCHAR(50),
                calibration_cost DECIMAL(10,2),
                calibration_status VARCHAR(30),
                laboratory_id INTEGER REFERENCES testing_laboratories(laboratory_id),
                remarks TEXT,
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 69. Training Records
        cursor.execute("""
            CREATE TABLE training_records (
                training_id SERIAL PRIMARY KEY,
                training_number VARCHAR(50) UNIQUE NOT NULL,
                employee_id INTEGER REFERENCES employees(employee_id),
                training_program VARCHAR(200),
                training_type VARCHAR(50),
                trainer_name VARCHAR(150),
                training_date DATE,
                training_duration INTEGER,
                training_location VARCHAR(100),
                training_materials TEXT,
                assessment_score DECIMAL(5,2),
                certification_achieved BOOLEAN DEFAULT FALSE,
                certificate_number VARCHAR(50),
                expiry_date DATE,
                training_cost DECIMAL(10,2),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # DOCUMENT MANAGEMENT ONTOLOGIES
        
        # 70. Document Types
        cursor.execute("""
            CREATE TABLE document_types (
                document_type_id SERIAL PRIMARY KEY,
                document_type_code VARCHAR(20) UNIQUE NOT NULL,
                document_type_name VARCHAR(100) NOT NULL,
                document_category VARCHAR(50),
                retention_period INTEGER,
                approval_required BOOLEAN DEFAULT FALSE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 71. Documents
        cursor.execute("""
            CREATE TABLE documents (
                document_id SERIAL PRIMARY KEY,
                document_number VARCHAR(50) UNIQUE NOT NULL,
                document_name VARCHAR(200) NOT NULL,
                document_type_id INTEGER REFERENCES document_types(document_type_id),
                document_description TEXT,
                version VARCHAR(20),
                file_location VARCHAR(500),
                file_size INTEGER,
                mime_type VARCHAR(100),
                author VARCHAR(150),
                creation_date DATE,
                last_modified_date DATE,
                approval_status VARCHAR(30),
                approved_by VARCHAR(150),
                department_id INTEGER REFERENCES departments(department_id),
                tags TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # HIERARCHICAL COMPONENT ONTOLOGIES
        
        # 72. Components
        cursor.execute("""
            CREATE TABLE components (
                component_id SERIAL PRIMARY KEY,
                component_number VARCHAR(50) UNIQUE NOT NULL,
                component_name VARCHAR(200),
                component_type VARCHAR(50),
                component_category VARCHAR(50),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                part_number VARCHAR(100),
                serial_number VARCHAR(100),
                specifications TEXT,
                material_composition VARCHAR(200),
                dimensions VARCHAR(100),
                weight DECIMAL(12,6),
                cost DECIMAL(12,4),
                vendor_id INTEGER REFERENCES vendors(vendor_id),
                lead_time INTEGER,
                shelf_life INTEGER,
                storage_requirements TEXT,
                quality_grade VARCHAR(20),
                environmental_rating VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 73. Machines
        cursor.execute("""
            CREATE TABLE machines (
                machine_id SERIAL PRIMARY KEY,
                machine_number VARCHAR(50) UNIQUE NOT NULL,
                machine_name VARCHAR(200),
                machine_type VARCHAR(50),
                machine_category VARCHAR(50),
                production_line_id INTEGER REFERENCES production_lines(line_id),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                serial_number VARCHAR(100),
                installation_date DATE,
                commissioning_date DATE,
                capacity DECIMAL(15,4),
                power_rating DECIMAL(10,2),
                voltage_rating VARCHAR(20),
                operating_pressure DECIMAL(8,2),
                operating_temperature_range VARCHAR(50),
                floor_space DECIMAL(8,2),
                height DECIMAL(6,2),
                weight DECIMAL(10,2),
                maintenance_schedule VARCHAR(100),
                safety_features TEXT,
                control_system VARCHAR(100),
                automation_level VARCHAR(50),
                energy_efficiency_rating VARCHAR(20),
                environmental_impact_rating VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 74. Bill of Materials (BOM)
        cursor.execute("""
            CREATE TABLE bill_of_materials (
                bom_id SERIAL PRIMARY KEY,
                bom_number VARCHAR(50) UNIQUE NOT NULL,
                parent_material_id INTEGER REFERENCES materials(material_id),
                parent_quantity DECIMAL(15,4),
                bom_status VARCHAR(30),
                effective_date DATE,
                expiry_date DATE,
                bom_type VARCHAR(30),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 75. BOM Items
        cursor.execute("""
            CREATE TABLE bom_items (
                bom_item_id SERIAL PRIMARY KEY,
                bom_id INTEGER REFERENCES bill_of_materials(bom_id),
                component_material_id INTEGER REFERENCES materials(material_id),
                component_quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                scrap_percentage DECIMAL(5,2),
                operation_number VARCHAR(20),
                lead_time_offset INTEGER,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 76. Inventory Locations
        cursor.execute("""
            CREATE TABLE inventory_locations (
                location_id SERIAL PRIMARY KEY,
                location_code VARCHAR(50) UNIQUE NOT NULL,
                location_name VARCHAR(200),
                location_type VARCHAR(50),
                warehouse_id INTEGER,
                plant_id INTEGER REFERENCES plants(plant_id),
                zone VARCHAR(20),
                aisle VARCHAR(20),
                rack VARCHAR(20),
                bin VARCHAR(20),
                capacity DECIMAL(15,4),
                capacity_unit VARCHAR(20),
                temperature_controlled BOOLEAN DEFAULT FALSE,
                humidity_controlled BOOLEAN DEFAULT FALSE,
                hazmat_certified BOOLEAN DEFAULT FALSE,
                security_level VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 77. Stock On Hand
        cursor.execute("""
            CREATE TABLE stock_on_hand (
                stock_id SERIAL PRIMARY KEY,
                material_id INTEGER REFERENCES materials(material_id),
                location_id INTEGER REFERENCES inventory_locations(location_id),
                batch_number VARCHAR(50),
                quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                quality_status VARCHAR(30),
                expiry_date DATE,
                last_movement_date DATE,
                value DECIMAL(15,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 78. Material Movements
        cursor.execute("""
            CREATE TABLE material_movements (
                movement_id SERIAL PRIMARY KEY,
                movement_number VARCHAR(50) UNIQUE NOT NULL,
                movement_type VARCHAR(30),
                material_id INTEGER REFERENCES materials(material_id),
                quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                from_location_id INTEGER REFERENCES inventory_locations(location_id),
                to_location_id INTEGER REFERENCES inventory_locations(location_id),
                movement_date TIMESTAMP,
                reference_document VARCHAR(50),
                reason_code VARCHAR(30),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 79. General Ledger Entries
        cursor.execute("""
            CREATE TABLE general_ledger_entries (
                entry_id SERIAL PRIMARY KEY,
                journal_number VARCHAR(50),
                posting_date DATE,
                fiscal_year INTEGER,
                fiscal_period INTEGER,
                gl_account_id INTEGER REFERENCES gl_accounts(account_id),
                cost_center_id INTEGER REFERENCES cost_centers(cost_center_id),
                profit_center_id INTEGER REFERENCES profit_centers(profit_center_id),
                debit_amount DECIMAL(15,2),
                credit_amount DECIMAL(15,2),
                currency VARCHAR(10),
                reference_document VARCHAR(50),
                document_type VARCHAR(30),
                text_description VARCHAR(200),
                created_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 80. Budget Planning
        cursor.execute("""
            CREATE TABLE budget_planning (
                budget_id SERIAL PRIMARY KEY,
                budget_code VARCHAR(50) UNIQUE NOT NULL,
                budget_name VARCHAR(200),
                budget_type VARCHAR(30),
                fiscal_year INTEGER,
                department_id INTEGER REFERENCES departments(department_id),
                cost_center_id INTEGER REFERENCES cost_centers(cost_center_id),
                budget_amount DECIMAL(15,2),
                currency VARCHAR(10),
                approval_status VARCHAR(30),
                approved_by VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 81. Budget Lines
        cursor.execute("""
            CREATE TABLE budget_lines (
                budget_line_id SERIAL PRIMARY KEY,
                budget_id INTEGER REFERENCES budget_planning(budget_id),
                gl_account_id INTEGER REFERENCES gl_accounts(account_id),
                period INTEGER,
                budget_amount DECIMAL(15,2),
                actual_amount DECIMAL(15,2),
                variance_amount DECIMAL(15,2),
                variance_percentage DECIMAL(5,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 82. Asset Master
        cursor.execute("""
            CREATE TABLE asset_master (
                asset_id SERIAL PRIMARY KEY,
                asset_number VARCHAR(50) UNIQUE NOT NULL,
                asset_description VARCHAR(200),
                asset_class VARCHAR(50),
                asset_type VARCHAR(50),
                acquisition_date DATE,
                acquisition_value DECIMAL(15,2),
                depreciation_method VARCHAR(30),
                useful_life_years INTEGER,
                residual_value DECIMAL(15,2),
                current_book_value DECIMAL(15,2),
                location_id INTEGER REFERENCES inventory_locations(location_id),
                responsible_person VARCHAR(100),
                vendor_id INTEGER REFERENCES vendors(vendor_id),
                warranty_expiry DATE,
                disposal_date DATE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 83. Depreciation Schedule
        cursor.execute("""
            CREATE TABLE depreciation_schedule (
                depreciation_id SERIAL PRIMARY KEY,
                asset_id INTEGER REFERENCES asset_master(asset_id),
                fiscal_year INTEGER,
                fiscal_period INTEGER,
                depreciation_amount DECIMAL(15,2),
                accumulated_depreciation DECIMAL(15,2),
                book_value DECIMAL(15,2),
                posted BOOLEAN DEFAULT FALSE,
                posting_date DATE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # 84. Tax Codes
        cursor.execute("""
            CREATE TABLE tax_codes (
                tax_code_id SERIAL PRIMARY KEY,
                tax_code VARCHAR(20) UNIQUE NOT NULL,
                tax_description VARCHAR(200),
                tax_type VARCHAR(30),
                tax_rate DECIMAL(5,2),
                tax_jurisdiction VARCHAR(100),
                gl_account_id INTEGER REFERENCES gl_accounts(account_id),
                effective_date DATE,
                expiry_date DATE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        # 85. Exchange Rates
        cursor.execute("""
            CREATE TABLE exchange_rates (
                rate_id SERIAL PRIMARY KEY,
                from_currency VARCHAR(10),
                to_currency VARCHAR(10),
                exchange_rate DECIMAL(15,6),
                rate_type VARCHAR(30),
                effective_date DATE,
                source VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(from_currency, to_currency, rate_type, effective_date)
            )
        """)
        
        # 86. Notification Templates
        cursor.execute("""
            CREATE TABLE notification_templates (
                template_id SERIAL PRIMARY KEY,
                template_code VARCHAR(50) UNIQUE NOT NULL,
                template_name VARCHAR(200),
                notification_type VARCHAR(50),
                subject_template TEXT,
                body_template TEXT,
                recipient_roles VARCHAR(200),
                trigger_events VARCHAR(200),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE
            )
        """)
        
        self.conn.commit()
        cursor.close()
        print("✅ Created all 86 PostgreSQL tables successfully")
        
    def populate_all_data(self):
        """Populate all tables with data in correct dependency order"""
        cursor = self.conn.cursor()
        
        print("\n📊 Starting data population...")
        
        # PHASE 1: HIERARCHICAL DATA (Corporation → Factory → Plant → Department)
        self._populate_corporations(cursor)
        self._populate_factories(cursor)
        self._populate_plants(cursor)
        self._populate_production_lines(cursor)
        self._populate_departments(cursor)
        
        # PHASE 2: MASTER DATA (No dependencies)
        self._populate_vendors(cursor)
        self._populate_customers(cursor)
        self._populate_materials(cursor)
        self._populate_contractors(cursor)
        self._populate_freight_carriers(cursor)
        self._populate_banks(cursor)
        self._populate_insurance_companies(cursor)
        self._populate_government_agencies(cursor)
        self._populate_certification_bodies(cursor)
        self._populate_testing_laboratories(cursor)
        self._populate_technology_partners(cursor)
        self._populate_utility_providers(cursor)
        self._populate_environmental_services(cursor)
        
        # PHASE 3: EMPLOYEES AND ROLES
        self._populate_employees(cursor)
        self._populate_role_profiles(cursor)
        
        # PHASE 4: ORGANIZATIONAL DATA
        self._populate_business_units(cursor)
        self._populate_legal_entities(cursor)
        self._populate_cost_centers(cursor)
        
        # PHASE 5: FINANCIAL DATA
        self._populate_gl_accounts(cursor)
        self._populate_cost_elements(cursor)
        self._populate_profit_centers(cursor)
        
        # PHASE 6: TRANSACTIONAL DATA
        self._populate_contracts(cursor)
        self._populate_projects(cursor)
        self._populate_purchase_orders(cursor)
        self._populate_sales_orders(cursor)
        self._populate_invoices(cursor)
        self._populate_payments(cursor)
        self._populate_shipments(cursor)
        self._populate_permits_licenses(cursor)
        self._populate_audit_records(cursor)
        self._populate_calibration_records(cursor)
        self._populate_training_records(cursor)
        
        # PHASE 7: INVENTORY AND PRODUCTION
        self._populate_components(cursor)
        self._populate_machines(cursor)
        self._populate_bill_of_materials(cursor)
        self._populate_inventory_locations(cursor)
        self._populate_stock_on_hand(cursor)
        
        # PHASE 8: SUPPORTING DATA
        self._populate_document_management(cursor)
        self._populate_financial_transactions(cursor)
        self._populate_assets(cursor)
        self._populate_tax_and_currency(cursor)
        
        self.conn.commit()
        cursor.close()
        print("✅ Completed all data population successfully")
        
    def _populate_corporations(self, cursor):
        """Populate corporations table"""
        print("  📊 Populating corporations...")
        
        corporations_data = []
        for i in range(SCALE_FACTORS['corporations']):
            corporations_data.append((
                f'CORP{i+1:03d}',
                f'Global Manufacturing Corporation {i+1}',
                'Public Limited Company',
                'New York, USA',
                fake.date_between(start_date='-30y', end_date='-10y'),
                'NYSE',
                f'GMC{i+1}',
                SCALE_FACTORS['employees'],
                50000000000.00,  # $50B revenue
                5000000000.00,   # $5B profit
                75000000000.00,  # $75B market cap
                100000000000.00, # $100B assets
                25000000000.00,  # $25B liabilities
                75000000000.00,  # $75B equity
                SCALE_FACTORS['factories'],
                'North America, Europe, Asia, South America',
                'Manufacturing, Services, Technology',
                'Industrial Equipment, Consumer Goods, Technology Solutions',
                'Market Leader',
                15.5,  # market share
                85.0,  # innovation index
                90.0,  # sustainability index
                'A+',  # governance rating
                'Low',  # risk rating
                'AA',   # credit rating
                87.5,   # ESG score
                True
            ))
        
        cursor.executemany("""
            INSERT INTO corporations (
                corporation_code, corporation_name, legal_structure, headquarters_location,
                incorporation_date, stock_exchange_listing, ticker_symbol, number_of_employees,
                annual_revenue, annual_profit, market_capitalization, total_assets,
                total_liabilities, shareholders_equity, number_of_factories, global_presence,
                business_segments, product_portfolio, competitive_position, market_share,
                innovation_index, sustainability_index, governance_rating, risk_rating,
                credit_rating, esg_score, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, corporations_data)
        
    def _populate_factories(self, cursor):
        """Populate factories table"""
        print("  📊 Populating factories...")
        
        # Get corporation IDs
        cursor.execute("SELECT corporation_id FROM corporations")
        corp_ids = [row[0] for row in cursor.fetchall()]
        
        factories_data = []
        countries = ['USA', 'Germany', 'China', 'Mexico', 'India', 'Brazil', 'Japan', 'UK', 'France', 'Italy']
        
        for i in range(SCALE_FACTORS['factories']):
            factories_data.append((
                f'FAC{i+1:03d}',
                f'Manufacturing Factory {i+1} - {fake.city()}',
                random.choice(['Assembly', 'Processing', 'Fabrication', 'Mixed']),
                random.choice(corp_ids),
                f'{fake.city()}, {random.choice(countries)}',
                random.choice(countries),
                fake.state(),
                fake.date_between(start_date='-25y', end_date='-5y'),
                round(random.uniform(50000, 500000), 2),  # total area
                round(random.uniform(30000, 300000), 2),  # built area
                round(random.uniform(20000, 200000), 2),  # production area
                round(random.uniform(5000, 50000), 2),    # storage area
                round(random.uniform(2000, 20000), 2),    # office area
                random.randint(5, 50),  # buildings
                random.randint(10, 100),  # production lines
                random.randint(500, 10000),  # employees
                round(random.uniform(1000000, 10000000), 4),  # production capacity
                round(random.uniform(800000, 9000000), 4),    # annual production
                round(random.uniform(70, 95), 2),  # capacity utilization
                round(random.uniform(1000000, 5000000), 2),  # energy consumption
                round(random.uniform(500000, 2000000), 2),   # water consumption
                round(random.uniform(10000, 100000), 2),     # waste generation
                'ISO14001, ISO50001',
                'ISO45001, OHSAS18001',
                'ISO9001, IATF16949',
                random.choice(['High', 'Medium', 'Low']),
                random.choice(['Advanced', 'Moderate', 'Basic']),
                random.choice(['A', 'B', 'C']),
                round(random.uniform(70, 95), 2),  # operational excellence
                round(random.uniform(80, 98), 2),  # customer satisfaction
                random.choice(['Excellent', 'Good', 'Average']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO factories (
                factory_code, factory_name, factory_type, corporation_id, location,
                country, region, established_date, total_area, built_up_area,
                production_area, storage_area, office_area, number_of_buildings,
                number_of_production_lines, total_employees, production_capacity,
                annual_production, capacity_utilization, energy_consumption,
                water_consumption, waste_generation, environmental_certifications,
                safety_certifications, quality_certifications, automation_level,
                technology_adoption_level, sustainability_rating, operational_excellence_score,
                customer_satisfaction_score, financial_performance_rating, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, factories_data)
        
    def _populate_plants(self, cursor):
        """Populate plants table"""
        print("  📊 Populating plants...")
        
        # Get factory and corporation IDs
        cursor.execute("SELECT factory_id, corporation_id FROM factories")
        factory_data = cursor.fetchall()
        
        plants_data = []
        for i in range(SCALE_FACTORS['plants']):
            factory_id, corp_id = random.choice(factory_data)
            
            plants_data.append((
                f'PLT{i+1:04d}',
                f'Plant {i+1:04d} - {fake.city()}',
                f'Manufacturing plant specializing in {random.choice(["Assembly", "Processing", "Packaging", "Testing"])}',
                factory_id,
                corp_id,
                fake.country(),
                fake.state(),
                fake.city(),
                fake.postcode(),
                fake.address(),
                random.choice(['Production', 'Assembly', 'Distribution', 'Service']),
                'STANDARD',
                random.choice(['UTC-8', 'UTC-5', 'UTC', 'UTC+1', 'UTC+8']),
                'English',
                'USD',
                f'PLT{i+1:04d}',
                round(random.uniform(10000, 100000), 4),
                round(random.uniform(70, 95), 2),
                random.randint(100, 5000),
                fake.date_between(start_date='-20y', end_date='-2y'),
                'ISO9001, ISO14001, ISO45001',
                'Full Compliance',
                True
            ))
        
        cursor.executemany("""
            INSERT INTO plants (
                plant_code, plant_name, plant_description, factory_id, corporation_id,
                country, region, city, postal_code, street_address, plant_category,
                factory_calendar, time_zone, language, currency, planning_plant,
                production_capacity, capacity_utilization, employee_count, established_date,
                certification_status, environmental_compliance, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, plants_data)
        
    def _populate_production_lines(self, cursor):
        """Populate production lines table"""
        print("  📊 Populating production lines...")
        
        # Get plant and factory IDs
        cursor.execute("SELECT plant_id, factory_id FROM plants")
        plant_factory_data = cursor.fetchall()
        
        lines_data = []
        line_types = ['Assembly', 'Machining', 'Welding', 'Painting', 'Packaging', 'Testing', 'Inspection']
        
        for i in range(SCALE_FACTORS['production_lines']):
            plant_id, factory_id = random.choice(plant_factory_data)
            
            lines_data.append((
                f'LINE{i+1:05d}',
                f'Production Line {i+1:05d}',
                random.choice(line_types),
                f'{random.choice(line_types)} Operations',
                plant_id,
                factory_id,
                fake.name(),  # line manager
                round(random.uniform(1000, 10000), 4),  # design capacity
                round(random.uniform(900, 9500), 4),    # effective capacity
                round(random.uniform(800, 9000), 4),    # current capacity
                round(random.uniform(70, 95), 2),       # capacity utilization
                round(random.uniform(75, 98), 2),       # line efficiency
                round(random.uniform(70, 90), 2),       # OEE target
                round(random.uniform(65, 85), 2),       # current OEE
                round(random.uniform(90, 99), 2),       # availability target
                round(random.uniform(85, 98), 2),       # performance target
                round(random.uniform(95, 99.9), 2),     # quality target
                round(random.uniform(10, 300), 2),      # cycle time
                round(random.uniform(15, 120), 2),      # changeover time
                round(random.uniform(10, 60), 2),       # setup time
                random.randint(5, 50),                   # operators
                random.choice(['2-Shift', '3-Shift', '24/7']),
                round(random.uniform(16, 24), 2),       # operating hours
                'Daily 2-4 AM',                          # maintenance window
                'Mixed products with varying complexity',
                random.choice(['High', 'Medium', 'Low']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO production_lines (
                line_code, line_name, line_type, line_category, plant_id, factory_id,
                line_manager, design_capacity, effective_capacity, current_capacity,
                capacity_utilization, line_efficiency, oee_target, current_oee,
                availability_target, performance_target, quality_target, cycle_time,
                changeover_time, setup_time, number_of_operators, shift_pattern,
                operating_hours_per_day, maintenance_window, product_mix, automation_level,
                is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, lines_data)
        
    def _populate_departments(self, cursor):
        """Populate departments table"""
        print("  📊 Populating departments...")
        
        # Get plant IDs
        cursor.execute("SELECT plant_id FROM plants")
        plant_ids = [row[0] for row in cursor.fetchall()]
        
        departments_data = []
        dept_types = [
            'Production', 'Quality', 'Maintenance', 'Engineering', 'Supply Chain',
            'Finance', 'HR', 'IT', 'Safety', 'Environmental', 'R&D', 'Sales',
            'Procurement', 'Warehouse', 'Shipping'
        ]
        
        for i in range(SCALE_FACTORS['departments']):
            departments_data.append((
                f'DEPT{i+1:05d}',
                f'{random.choice(dept_types)} Department {i+1:05d}',
                f'Responsible for {random.choice(dept_types).lower()} operations',
                None,  # parent_department_id (some can be hierarchical)
                random.choice(plant_ids),
                None,  # department_head_employee_id (will update later)
                f'CC{random.randint(10000, 99999)}',
                round(random.uniform(100000, 10000000), 2),
                random.randint(5, 200),
                random.choice(dept_types),
                f'Building {random.randint(1, 10)}',
                fake.date_between(start_date='-15y', end_date='-1y'),
                'Matrix',
                'KPIs: Efficiency, Quality, Cost, Safety',
                'Achieve operational excellence and continuous improvement',
                True
            ))
        
        cursor.executemany("""
            INSERT INTO departments (
                department_code, department_name, department_description, parent_department_id,
                plant_id, department_head_employee_id, cost_center, budget_amount,
                employee_count, functional_area, location, establishment_date,
                reporting_structure, performance_metrics, objectives, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, departments_data)
        
    def _populate_vendors(self, cursor):
        """Populate vendors table"""
        print("  📊 Populating vendors...")
        
        vendors_data = []
        vendor_types = ['Manufacturer', 'Distributor', 'Service Provider', 'Contractor', 'Consultant']
        industries = ['Manufacturing', 'Technology', 'Chemicals', 'Electronics', 'Machinery', 'Services']
        
        for i in range(SCALE_FACTORS['vendors']):
            vendors_data.append((
                f'V{i+1:08d}',
                fake.company() + ' ' + random.choice(['Inc.', 'LLC', 'Corp.', 'Ltd.', 'GmbH']),
                random.choice(vendor_types),
                random.choice(industries),
                fake.country(),
                fake.state(),
                fake.city(),
                fake.postcode(),
                fake.address(),
                fake.phone_number(),
                fake.company_email(),
                fake.url(),
                fake.name(),
                fake.ssn(),
                random.choice(['USD', 'EUR', 'GBP', 'JPY', 'CNY']),
                random.choice(['Net 30', 'Net 45', 'Net 60', '2/10 Net 30']),
                random.choice(['EXW', 'FOB', 'CIF', 'DDP']),
                random.choice(['Strategic', 'Preferred', 'Approved', 'Conditional']),
                round(random.uniform(10000, 5000000), 2),
                random.choice(['AAA', 'AA', 'A', 'BBB', 'BB']),
                random.choice(['Excellent', 'Good', 'Fair', 'Poor']),
                random.choice(['Excellent', 'Good', 'Fair', 'Poor']),
                random.choice(['Very Competitive', 'Competitive', 'Average', 'Expensive']),
                'ISO9001, ISO14001',
                random.choice([True, False]),
                False,
                fake.date_between(start_date='-2y', end_date='-1m'),
                fake.date_between(start_date='+1m', end_date='+1y'),
                fake.date_between(start_date='-3y', end_date='-1y'),
                fake.date_between(start_date='+1y', end_date='+3y'),
                fake.name(),
                True
            ))
        
        # Insert in batches
        batch_size = 1000
        for i in range(0, len(vendors_data), batch_size):
            batch = vendors_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO vendors (
                    vendor_number, vendor_name, vendor_type, industry_sector, country,
                    region, city, postal_code, street_address, phone_number, email_address,
                    website_url, contact_person, tax_number, currency, payment_terms,
                    incoterms, vendor_category, credit_limit, credit_rating, quality_rating,
                    delivery_rating, price_competitiveness, certification_status,
                    preferred_vendor, blocked_status, last_evaluation_date, next_evaluation_date,
                    contract_start_date, contract_end_date, created_by, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_customers(self, cursor):
        """Populate customers table"""
        print("  📊 Populating customers...")
        
        customers_data = []
        customer_types = ['OEM', 'Distributor', 'Retailer', 'End User', 'Government']
        industries = ['Automotive', 'Aerospace', 'Electronics', 'Healthcare', 'Consumer Goods', 'Industrial']
        
        for i in range(SCALE_FACTORS['customers']):
            customers_data.append((
                f'C{i+1:08d}',
                fake.company() + ' ' + random.choice(['Inc.', 'LLC', 'Corp.', 'Ltd.']),
                random.choice(customer_types),
                random.choice(industries),
                fake.country(),
                fake.state(),
                fake.city(),
                fake.postcode(),
                fake.address(),
                fake.phone_number(),
                fake.company_email(),
                fake.url(),
                fake.name(),
                fake.ssn(),
                random.choice(['USD', 'EUR', 'GBP', 'JPY', 'CNY']),
                random.choice(['Net 30', 'Net 45', 'Net 60', 'Prepayment']),
                round(random.uniform(50000, 10000000), 2),
                random.choice(['AAA', 'AA', 'A', 'BBB', 'BB']),
                random.choice(['01', '02', '03', '04']),
                round(random.uniform(0, 15), 2),
                f'SO{random.randint(1000, 9999)}',
                random.choice(['Direct', 'Distribution', 'Online']),
                f'H{random.randint(100, 999)}',
                random.choice(['A', 'B', 'C']),
                fake.name(),
                fake.name(),
                f'Territory {random.randint(1, 50)}',
                random.choice(industries),
                fake.date_between(start_date='-10y', end_date='-1d'),
                fake.date_between(start_date='-30d', end_date='now'),
                random.randint(0, 1000),
                round(random.uniform(0, 50000000), 2),
                True
            ))
        
        # Insert in batches
        batch_size = 1000
        for i in range(0, len(customers_data), batch_size):
            batch = customers_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO customers (
                    customer_number, customer_name, customer_type, industry_sector,
                    country, region, city, postal_code, street_address, phone_number,
                    email_address, website_url, contact_person, tax_number, currency,
                    payment_terms, credit_limit, credit_rating, price_group,
                    discount_percentage, sales_organization, distribution_channel,
                    customer_hierarchy, abc_classification, sales_representative,
                    account_manager, territory, market_segment, customer_since,
                    last_order_date, total_orders_ytd, total_revenue_ytd, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_materials(self, cursor):
        """Populate materials table"""
        print("  📊 Populating materials...")
        
        # Get vendor IDs
        cursor.execute("SELECT vendor_id FROM vendors LIMIT 1000")
        vendor_ids = [row[0] for row in cursor.fetchall()]
        
        materials_data = []
        material_types = ['Raw Material', 'Semi-Finished', 'Finished Good', 'Spare Part', 'Consumable']
        material_groups = ['Metals', 'Plastics', 'Electronics', 'Chemicals', 'Packaging', 'Tools']
        
        for i in range(SCALE_FACTORS['materials']):
            materials_data.append((
                f'MAT{i+1:010d}',
                fake.catch_phrase() + ' ' + random.choice(['Component', 'Part', 'Assembly', 'Material']),
                random.choice(material_types),
                random.choice(['EA', 'KG', 'L', 'M', 'BOX', 'PC']),
                random.choice(material_groups),
                fake.name(),
                fake.name(),
                'Active',
                round(random.uniform(0.01, 100), 6),
                round(random.uniform(0.01, 95), 6),
                round(random.uniform(0.001, 10), 6),
                random.randint(0, 365),
                random.choice(['A', 'B', 'C']),
                round(random.uniform(0.10, 1000), 4),
                round(random.uniform(0.10, 950), 4),
                round(random.uniform(0.10, 900), 4),
                'Standard',
                f'PC{random.randint(1000, 9999)}',
                'Available',
                random.choice(['Make', 'Buy', 'Both']),
                'None',
                random.choice(['Fixed', 'Lot-for-Lot', 'EOQ']),
                round(random.uniform(0, 1000), 4),
                round(random.uniform(10, 500), 4),
                round(random.uniform(1000, 10000), 4),
                round(random.uniform(1, 100), 4),
                round(random.uniform(1, 10), 4),
                random.choice(vendor_ids) if vendor_ids else None,
                True
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(materials_data), batch_size):
            batch = materials_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO materials (
                    material_number, material_description, material_type, base_unit_of_measure,
                    material_group, created_by, last_modified_by, status, gross_weight,
                    net_weight, volume, shelf_life, abc_classification, standard_cost,
                    moving_average_price, last_purchase_price, valuation_class, profit_center,
                    plant_specific_material_status, procurement_type, special_procurement_type,
                    lot_size, safety_stock, reorder_point, maximum_stock, minimum_order_quantity,
                    rounding_value, vendor_id, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_contractors(self, cursor):
        """Populate contractors table"""
        print("  📊 Populating contractors...")
        
        contractors_data = []
        contractor_types = ['Construction', 'Maintenance', 'IT Services', 'Security', 'Cleaning']
        specializations = ['Electrical', 'Mechanical', 'Civil', 'HVAC', 'Plumbing', 'General']
        
        for i in range(SCALE_FACTORS['contractors']):
            contractors_data.append((
                f'CONT{i+1:06d}',
                fake.company() + ' Contractors',
                random.choice(contractor_types),
                random.choice(specializations),
                fake.country(),
                fake.state(),
                fake.city(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                f'LIC{random.randint(100000, 999999)}',
                fake.date_between(start_date='+1y', end_date='+3y'),
                round(random.uniform(100000, 10000000), 2),
                random.choice(['Excellent', 'Good', 'Fair']),
                random.choice(['Excellent', 'Good', 'Fair']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO contractors (
                contractor_number, contractor_name, contractor_type, specialization,
                country, region, city, contact_person, phone_number, email_address,
                license_number, license_expiry_date, insurance_coverage, safety_rating,
                performance_rating, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, contractors_data)
        
    def _populate_freight_carriers(self, cursor):
        """Populate freight carriers table"""
        print("  📊 Populating freight carriers...")
        
        carriers_data = []
        carrier_types = ['Trucking', 'Rail', 'Ocean', 'Air', 'Intermodal']
        
        for i in range(SCALE_FACTORS['freight_carriers']):
            carriers_data.append((
                f'FC{i+1:05d}',
                fake.company() + ' ' + random.choice(['Logistics', 'Transport', 'Freight', 'Shipping']),
                random.choice(carrier_types),
                random.choice(['Domestic', 'International', 'Global']),
                random.choice(['Truck', 'Rail', 'Ship', 'Air', 'Multi-modal']),
                fake.country(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.url(),
                fake.url() + '/tracking',
                random.choice(['Excellent', 'Good', 'Fair']),
                random.choice(['Competitive', 'Average', 'Premium']),
                random.choice(['Very Reliable', 'Reliable', 'Average']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO freight_carriers (
                carrier_number, carrier_name, carrier_type, service_area,
                transportation_modes, country, contact_person, phone_number,
                email_address, website_url, tracking_system_url, performance_rating,
                cost_rating, reliability_rating, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, carriers_data)
        
    def _populate_banks(self, cursor):
        """Populate banks table"""
        print("  📊 Populating banks...")
        
        banks_data = []
        bank_types = ['Commercial', 'Investment', 'Retail', 'Corporate', 'International']
        
        for i in range(SCALE_FACTORS['banks']):
            banks_data.append((
                f'BNK{i+1:04d}',
                fake.company() + ' Bank',
                random.choice(bank_types),
                f'{fake.lexify("????").upper()}{fake.lexify("????").upper()}',
                fake.numerify('####'),
                fake.country(),
                fake.city(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.name(),
                round(random.uniform(100000, 50000000), 2),
                round(random.uniform(1.5, 5.5), 4),
                round(random.uniform(100, 1000), 2),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO banks (
                bank_code, bank_name, bank_type, swift_code, routing_number,
                country, city, contact_person, phone_number, email_address,
                relationship_manager, credit_limit, interest_rate, service_charges,
                is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, banks_data)
        
    def _populate_insurance_companies(self, cursor):
        """Populate insurance companies table"""
        print("  📊 Populating insurance companies...")
        
        insurance_data = []
        insurance_types = ['General', 'Life', 'Health', 'Property', 'Liability']
        
        for i in range(SCALE_FACTORS['insurance_companies']):
            insurance_data.append((
                f'INS{i+1:04d}',
                fake.company() + ' Insurance',
                random.choice(insurance_types),
                'Property, Liability, Workers Comp',
                'Comprehensive, Basic, Premium',
                fake.country(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.name(),
                round(random.uniform(0.5, 5.0), 4),
                round(random.uniform(1000, 10000), 2),
                round(random.uniform(100000, 10000000), 2),
                random.choice(['Excellent', 'Good', 'Fair']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO insurance_companies (
                insurance_company_code, company_name, insurance_type, coverage_areas,
                policy_types, country, contact_person, phone_number, email_address,
                claims_contact, premium_rates, deductible_amounts, coverage_limits,
                service_rating, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, insurance_data)
        
    def _populate_government_agencies(self, cursor):
        """Populate government agencies table"""
        print("  📊 Populating government agencies...")
        
        agencies_data = []
        agency_types = ['Regulatory', 'Environmental', 'Safety', 'Trade', 'Tax', 'Labor']
        
        for i in range(SCALE_FACTORS['government_agencies']):
            agencies_data.append((
                f'GOV{i+1:05d}',
                fake.company() + ' ' + random.choice(['Agency', 'Department', 'Bureau', 'Commission']),
                random.choice(agency_types),
                random.choice(['Federal', 'State', 'Local']),
                'Manufacturing, Industrial Operations',
                fake.country(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.url() + '/gov',
                random.choice([True, False]),
                random.choice([True, False]),
                random.choice([True, False]),
                'Compliance with all applicable regulations',
                True
            ))
        
        cursor.executemany("""
            INSERT INTO government_agencies (
                agency_code, agency_name, agency_type, jurisdiction, regulatory_authority,
                country, contact_person, phone_number, email_address, website_url,
                licensing_authority, inspection_authority, enforcement_authority,
                compliance_requirements, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, agencies_data)
        
    def _populate_certification_bodies(self, cursor):
        """Populate certification bodies table"""
        print("  📊 Populating certification bodies...")
        
        cert_data = []
        cert_types = ['Quality', 'Environmental', 'Safety', 'Industry Specific']
        
        for i in range(SCALE_FACTORS['certification_bodies']):
            cert_data.append((
                f'CERT{i+1:04d}',
                fake.company() + ' Certification Services',
                random.choice(cert_types),
                random.choice(['IAF', 'ANAB', 'UKAS', 'DAkkS']),
                'ISO9001, ISO14001, ISO45001',
                fake.country(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.url(),
                3,  # validity period in years
                'Annual surveillance audits required',
                random.choice(['Annual', 'Semi-Annual', 'Quarterly']),
                round(random.uniform(5000, 50000), 2),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO certification_bodies (
                certification_code, organization_name, certification_type, accreditation_body,
                standards_covered, country, contact_person, phone_number, email_address,
                website_url, validity_period, renewal_requirements, audit_frequency,
                certification_cost, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, cert_data)
        
    def _populate_testing_laboratories(self, cursor):
        """Populate testing laboratories table"""
        print("  📊 Populating testing laboratories...")
        
        lab_data = []
        lab_types = ['Chemical', 'Mechanical', 'Electrical', 'Environmental', 'Materials']
        
        for i in range(SCALE_FACTORS['testing_laboratories']):
            lab_data.append((
                f'LAB{i+1:05d}',
                fake.company() + ' Testing Lab',
                random.choice(lab_types),
                random.choice(['ISO17025', 'A2LA', 'NVLAP']),
                'Chemical analysis, Physical testing, Environmental testing',
                fake.country(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.url(),
                random.randint(1, 30),  # turnaround time in days
                'ASTM, ISO, EN standards',
                'Spectrometers, Tensile testers, Environmental chambers',
                random.choice(['Excellent', 'Good', 'Fair']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO testing_laboratories (
                laboratory_code, laboratory_name, laboratory_type, accreditation_status,
                testing_capabilities, country, contact_person, phone_number,
                email_address, website_url, turnaround_time, testing_standards,
                equipment_list, quality_rating, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, lab_data)
        
    def _populate_technology_partners(self, cursor):
        """Populate technology partners table"""
        print("  📊 Populating technology partners...")
        
        tech_data = []
        partnership_types = ['Software', 'Hardware', 'Integration', 'Consulting', 'R&D']
        
        for i in range(SCALE_FACTORS['technology_partners']):
            tech_data.append((
                f'TECH{i+1:05d}',
                fake.company() + ' ' + random.choice(['Technologies', 'Solutions', 'Systems']),
                random.choice(partnership_types),
                random.choice(['AI/ML', 'IoT', 'Cloud', 'Analytics', 'Automation']),
                'Software development, System integration, Technical support',
                fake.country(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.url(),
                fake.date_between(start_date='-5y', end_date='-1y'),
                fake.date_between(start_date='+1y', end_date='+5y'),
                random.choice(['Platinum', 'Gold', 'Silver', 'Basic']),
                random.choice(['Leader', 'Innovator', 'Established', 'Emerging']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO technology_partners (
                partner_code, company_name, partnership_type, technology_focus,
                expertise_areas, country, contact_person, phone_number, email_address,
                website_url, partnership_start_date, partnership_end_date, support_level,
                innovation_rating, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, tech_data)
        
    def _populate_utility_providers(self, cursor):
        """Populate utility providers table"""
        print("  📊 Populating utility providers...")
        
        utility_data = []
        utility_types = ['Electricity', 'Gas', 'Water', 'Steam', 'Compressed Air']
        
        for i in range(SCALE_FACTORS['utility_providers']):
            utility_data.append((
                f'UTIL{i+1:04d}',
                fake.company() + ' ' + random.choice(['Power', 'Energy', 'Utilities']),
                random.choice(utility_types),
                f'{fake.city()} Metropolitan Area',
                round(random.uniform(1000, 100000), 4),
                fake.country(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.phone_number(),
                random.choice(['Monthly', 'Bi-Monthly', 'Quarterly']),
                random.choice(['Fixed', 'Variable', 'Tiered', 'Time-of-Use']),
                random.choice(['Excellent', 'Good', 'Fair']),
                random.choice(['A', 'B', 'C']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO utility_providers (
                utility_code, provider_name, utility_type, service_area, supply_capacity,
                country, contact_person, phone_number, email_address, emergency_contact,
                billing_cycle, rate_structure, reliability_rating, sustainability_rating,
                is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, utility_data)
        
    def _populate_environmental_services(self, cursor):
        """Populate environmental services table"""
        print("  📊 Populating environmental services...")
        
        env_data = []
        service_types = ['Waste Management', 'Air Quality', 'Water Treatment', 'Remediation', 'Consulting']
        
        for i in range(SCALE_FACTORS['environmental_services']):
            env_data.append((
                f'ENV{i+1:04d}',
                fake.company() + ' Environmental Services',
                random.choice(service_types),
                random.choice(['Sustainability', 'Compliance', 'Pollution Control', 'Conservation']),
                'EPA, OSHA, ISO14001 compliance',
                fake.country(),
                fake.name(),
                fake.phone_number(),
                fake.company_email(),
                fake.url(),
                'ISO14001, ISO50001',
                'Air, Water, Soil, Noise monitoring',
                random.choice(['Monthly', 'Quarterly', 'Annual']),
                random.choice(['Excellent', 'Good', 'Fair']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO environmental_services (
                service_code, company_name, service_type, environmental_focus,
                compliance_expertise, country, contact_person, phone_number,
                email_address, website_url, certification_status, monitoring_capabilities,
                reporting_frequency, performance_rating, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, env_data)
        
    def _populate_employees(self, cursor):
        """Populate employees table"""
        print("  📊 Populating employees...")
        
        # Get department and plant IDs
        cursor.execute("SELECT department_id, plant_id FROM departments")
        dept_plant_data = cursor.fetchall()
        
        employees_data = []
        role_types = [
            'CEO', 'COO', 'CFO', 'Plant Manager', 'Operations Manager',
            'Production Supervisor', 'Quality Manager', 'Quality Inspector',
            'Process Engineer', 'Industrial Engineer', 'Maintenance Manager',
            'Maintenance Technician', 'Machine Operator', 'Production Worker',
            'Warehouse Manager', 'Logistics Coordinator', 'Purchasing Manager',
            'Procurement Specialist', 'HR Manager', 'HR Specialist',
            'Finance Manager', 'Controller', 'Sales Manager', 'Sales Representative',
            'Customer Service Rep', 'IT Manager', 'IT Support Specialist'
        ]
        
        role_levels = {
            'CEO': 'Executive', 'COO': 'Executive', 'CFO': 'Executive',
            'Plant Manager': 'Executive', 'Operations Manager': 'Manager',
            'Production Supervisor': 'Supervisor', 'Quality Manager': 'Manager',
            'Quality Inspector': 'Staff', 'Process Engineer': 'Staff',
            'Industrial Engineer': 'Staff', 'Maintenance Manager': 'Manager',
            'Maintenance Technician': 'Staff', 'Machine Operator': 'Staff',
            'Production Worker': 'Staff', 'Warehouse Manager': 'Manager',
            'Logistics Coordinator': 'Staff', 'Purchasing Manager': 'Manager',
            'Procurement Specialist': 'Staff', 'HR Manager': 'Manager',
            'HR Specialist': 'Staff', 'Finance Manager': 'Manager',
            'Controller': 'Manager', 'Sales Manager': 'Manager',
            'Sales Representative': 'Staff', 'Customer Service Rep': 'Staff',
            'IT Manager': 'Manager', 'IT Support Specialist': 'Staff'
        }
        
        # Create employees
        for i in range(SCALE_FACTORS['employees']):
            dept_id, plant_id = random.choice(dept_plant_data)
            role_type = random.choice(role_types)
            
            employees_data.append((
                f'EMP{i+1:08d}',
                fake.first_name(),
                fake.last_name(),
                fake.name(),
                fake.company_email(),
                fake.phone_number(),
                fake.date_between(start_date='-20y', end_date='-1d'),
                None,  # termination_date
                'Active',
                role_type + ' - ' + fake.job(),
                dept_id,
                random.randint(1, max(1, i-1)) if i > 100 else None,  # manager_id
                plant_id,
                f'Plant {plant_id}',
                round(random.uniform(35000, 250000), 2),
                round(random.uniform(17, 120), 2),
                role_levels.get(role_type, 'Staff') != 'Executive',
                role_type,
                role_levels.get(role_type, 'Staff'),
                random.choice(['None', 'Basic', 'Confidential', 'Secret']),
                fake.text(max_nb_chars=200),
                fake.text(max_nb_chars=100),
                random.choice(['Excellent', 'Good', 'Average', 'Needs Improvement']),
                True
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(employees_data), batch_size):
            batch = employees_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO employees (
                    employee_number, first_name, last_name, full_name, email_address,
                    phone_number, hire_date, termination_date, employment_status,
                    job_title, department_id, manager_employee_id, plant_id,
                    work_location, salary_amount, hourly_rate, overtime_eligible,
                    role_type, role_level, security_clearance, skills, certifications,
                    performance_rating, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_role_profiles(self, cursor):
        """Populate all role profile tables"""
        print("  📊 Populating role profiles...")
        
        # Get employees by role type
        role_types = [
            'CEO', 'COO', 'CFO', 'Plant Manager', 'Operations Manager',
            'Production Supervisor', 'Quality Manager', 'Quality Inspector',
            'Process Engineer', 'Industrial Engineer', 'Maintenance Manager',
            'Maintenance Technician', 'Machine Operator', 'Production Worker',
            'Warehouse Manager', 'Logistics Coordinator', 'Purchasing Manager',
            'Procurement Specialist', 'HR Manager', 'HR Specialist',
            'Finance Manager', 'Controller', 'Sales Manager', 'Sales Representative',
            'Customer Service Rep', 'IT Manager', 'IT Support Specialist'
        ]
        
        for role_type in role_types:
            cursor.execute("""
                SELECT employee_id, plant_id FROM employees 
                WHERE role_type = %s 
                LIMIT %s
            """, (role_type, SCALE_FACTORS.get(role_type.lower().replace(' ', '_') + 's', 100)))
            
            employees = cursor.fetchall()
            
            if role_type == 'CEO' and employees:
                # Get corporation ID
                cursor.execute("SELECT corporation_id FROM corporations LIMIT 1")
                corp_id = cursor.fetchone()[0]
                
                ceo_data = []
                for emp_id, _ in employees[:SCALE_FACTORS['ceos']]:
                    ceo_data.append((
                        emp_id,
                        corp_id,
                        fake.date_between(start_date='-5y', end_date='-1y'),
                        fake.date_between(start_date='-5y', end_date='-1y'),
                        fake.text(max_nb_chars=200),
                        fake.text(max_nb_chars=200),
                        fake.text(max_nb_chars=200),
                        random.choice(['Transformational', 'Visionary', 'Collaborative']),
                        random.choice(['Excellent', 'Good']),
                        random.randint(10, 100),
                        random.choice(['Positive', 'Neutral', 'Mixed'])
                    ))
                
                if ceo_data:
                    cursor.executemany("""
                        INSERT INTO ceo_profiles (
                            employee_id, corporation_id, appointment_date, board_approval_date,
                            previous_experience, education_background, strategic_vision,
                            leadership_style, shareholder_relations, public_speaking_engagements,
                            media_coverage_rating
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, ceo_data)
                    
            elif role_type == 'COO' and employees:
                coo_data = []
                for emp_id, _ in employees[:SCALE_FACTORS['coos']]:
                    coo_data.append((
                        emp_id,
                        'Global Operations Management',
                        random.randint(100, 500),
                        'Revenue, Cost, Quality, Delivery metrics',
                        'Lean, Six Sigma, Digital Transformation',
                        True,
                        True,
                        True,
                        random.choice(['Excellent', 'Good']),
                        random.choice(['Excellent', 'Good'])
                    ))
                
                if coo_data:
                    cursor.executemany("""
                        INSERT INTO coo_profiles (
                            employee_id, operational_scope, direct_reports, operational_metrics,
                            process_improvement_initiatives, supply_chain_responsibility,
                            manufacturing_oversight, quality_systems_oversight,
                            operational_efficiency_rating, cost_management_rating
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, coo_data)
                    
            elif role_type == 'CFO' and employees:
                cfo_data = []
                for emp_id, _ in employees[:SCALE_FACTORS['cfos']]:
                    cfo_data.append((
                        emp_id,
                        True, True, True, True, True,
                        random.randint(3, 5),  # planning horizon
                        True, True, True,
                        'EBITDA, Cash Flow, ROCE, Working Capital'
                    ))
                
                if cfo_data:
                    cursor.executemany("""
                        INSERT INTO cfo_profiles (
                            employee_id, financial_reporting_responsibility, treasury_management,
                            investor_relations, risk_management_oversight, budgeting_process_ownership,
                            financial_planning_horizon, regulatory_compliance_oversight,
                            audit_committee_interaction, capital_structure_decisions,
                            financial_performance_metrics
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, cfo_data)
                    
            elif role_type == 'Plant Manager' and employees:
                plant_manager_data = []
                for emp_id, plant_id in employees[:SCALE_FACTORS['plant_managers']]:
                    plant_manager_data.append((
                        emp_id,
                        plant_id,
                        True, True, True, True, True, True, True, True, True,
                        'Safety, Quality, Delivery, Cost, People Development'
                    ))
                
                if plant_manager_data:
                    cursor.executemany("""
                        INSERT INTO plant_manager_profiles (
                            employee_id, plant_id, production_responsibility, safety_oversight,
                            quality_accountability, cost_management, environmental_compliance,
                            employee_development, capital_project_management,
                            supplier_relationship_management, continuous_improvement_initiatives,
                            performance_targets
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, plant_manager_data)
                    
            # Continue with all other role types...
            elif role_type == 'Operations Manager' and employees:
                ops_data = []
                for emp_id, _ in employees[:SCALE_FACTORS['operations_managers']]:
                    ops_data.append((
                        emp_id,
                        f'{random.choice(["Production", "Supply Chain", "Quality"])} Operations',
                        True, True, True, True, True, True, True, True,
                        'Efficiency, Utilization, Throughput, Quality'
                    ))
                
                if ops_data:
                    cursor.executemany("""
                        INSERT INTO operations_manager_profiles (
                            employee_id, operational_scope, production_planning, resource_allocation,
                            process_optimization, workflow_management, performance_monitoring,
                            team_coordination, problem_solving_responsibility, efficiency_improvement,
                            operational_kpis
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, ops_data)
                    
            elif role_type == 'Production Supervisor' and employees:
                supervisor_data = []
                for emp_id, _ in employees[:SCALE_FACTORS['production_supervisors']]:
                    supervisor_data.append((
                        emp_id,
                        f'Line {random.randint(1, 100)}',
                        random.choice(['Day', 'Night', 'Swing']),
                        random.randint(10, 50),
                        True, True, True, True, True, True, True
                    ))
                
                if supervisor_data:
                    cursor.executemany("""
                        INSERT INTO production_supervisor_profiles (
                            employee_id, production_line_assignment, shift_responsibility,
                            team_size, safety_enforcement, quality_control_oversight,
                            productivity_monitoring, equipment_maintenance_coordination,
                            training_delivery, disciplinary_authority,
                            performance_evaluation_responsibility
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, supervisor_data)
                    
            # Add all remaining role types...
            
    def _populate_business_units(self, cursor):
        """Populate business units table"""
        print("  📊 Populating business units...")
        
        # Get corporation ID
        cursor.execute("SELECT corporation_id FROM corporations LIMIT 1")
        corp_id = cursor.fetchone()[0]
        
        bu_data = []
        bu_types = ['Manufacturing', 'Services', 'Technology', 'Distribution', 'R&D']
        
        for i in range(SCALE_FACTORS['business_units']):
            bu_data.append((
                f'BU{i+1:04d}',
                f'{random.choice(bu_types)} Business Unit {i+1}',
                f'Responsible for {random.choice(bu_types).lower()} operations',
                None,  # parent_business_unit_id
                corp_id,
                random.choice(bu_types),
                f'PC{random.randint(1000, 9999)}',
                f'CC{random.randint(10000, 99999)}',
                fake.name(),
                fake.name(),
                fake.date_between(start_date='-10y', end_date='-1y'),
                None,  # end_date
                random.choice(bu_types),
                random.choice(['Global', 'Regional', 'Local']),
                'USD',
                round(random.uniform(10000000, 1000000000), 2),
                round(random.uniform(8000000, 800000000), 2),
                random.randint(100, 5000),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO business_units (
                business_unit_code, business_unit_name, business_unit_description,
                parent_business_unit_id, corporation_id, business_unit_type,
                profit_center, cost_center, budget_responsible_person,
                business_unit_manager, start_date, end_date, functional_area,
                geographical_coverage, currency, revenue_target, cost_budget,
                headcount_budget, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, bu_data)
        
    def _populate_legal_entities(self, cursor):
        """Populate legal entities table"""
        print("  📊 Populating legal entities...")
        
        # Get corporation ID
        cursor.execute("SELECT corporation_id FROM corporations LIMIT 1")
        corp_id = cursor.fetchone()[0]
        
        entity_data = []
        entity_types = ['Corporation', 'LLC', 'Partnership', 'Subsidiary', 'Branch']
        
        for i in range(SCALE_FACTORS['legal_entities']):
            entity_data.append((
                f'LE{i+1:04d}',
                f'Legal Entity {i+1} - {fake.company()}',
                random.choice(entity_types),
                corp_id,
                fake.date_between(start_date='-20y', end_date='-1y'),
                fake.country(),
                fake.ssn(),
                fake.address(),
                f'REG{random.randint(100000, 999999)}',
                fake.name(),
                fake.name(),
                round(random.uniform(1000000, 100000000), 2),
                'Various shareholders',
                'Quarterly reports required',
                'Compliant',
                fake.iban(),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO legal_entities (
                entity_code, entity_name, entity_type, corporation_id,
                incorporation_date, jurisdiction, tax_identification_number,
                registered_address, business_registration_number, legal_representative,
                authorized_signatory, capital_structure, shareholding_structure,
                regulatory_reporting_requirements, compliance_status, bank_accounts,
                is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, entity_data)
        
    def _populate_cost_centers(self, cursor):
        """Populate cost centers table"""
        print("  📊 Populating cost centers...")
        
        # Get department IDs
        cursor.execute("SELECT department_id FROM departments LIMIT 500")
        dept_ids = [row[0] for row in cursor.fetchall()]
        
        cc_data = []
        cc_types = ['Production', 'Support', 'Administrative', 'Research', 'Sales']
        
        for i in range(SCALE_FACTORS['cost_centers']):
            cc_data.append((
                f'CC{i+1:06d}',
                f'Cost Center {i+1:06d}',
                random.choice(cc_types),
                random.choice(dept_ids) if dept_ids else None,
                fake.name(),
                round(random.uniform(50000, 5000000), 2),
                round(random.uniform(40000, 4500000), 2),
                round(random.uniform(-100000, 100000), 2),
                'USD',
                datetime.datetime.now().year,
                'Active',
                random.randint(1, 5),
                None,  # parent_cost_center_id
                random.choice(['Headcount', 'Square Footage', 'Machine Hours', 'Direct']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO cost_centers (
                cost_center_code, cost_center_name, cost_center_type, department_id,
                responsible_person, budget_amount, actual_amount, variance_amount,
                currency, fiscal_year, status, hierarchy_level, parent_cost_center_id,
                allocation_basis, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, cc_data)
        
    def _populate_gl_accounts(self, cursor):
        """Populate GL accounts (chart of accounts)"""
        print("  📊 Populating GL accounts...")
        
        gl_data = []
        
        # Standard account structure
        accounts = [
            # Assets (1000-1999)
            ('1000', 'Cash and Cash Equivalents', 'Asset', 'Current Asset', None, 1, 'Debit'),
            ('1100', 'Accounts Receivable', 'Asset', 'Current Asset', None, 1, 'Debit'),
            ('1200', 'Inventory', 'Asset', 'Current Asset', None, 1, 'Debit'),
            ('1210', 'Raw Materials', 'Asset', 'Current Asset', 3, 2, 'Debit'),
            ('1220', 'Work in Process', 'Asset', 'Current Asset', 3, 2, 'Debit'),
            ('1230', 'Finished Goods', 'Asset', 'Current Asset', 3, 2, 'Debit'),
            ('1500', 'Property Plant Equipment', 'Asset', 'Fixed Asset', None, 1, 'Debit'),
            
            # Liabilities (2000-2999)
            ('2000', 'Accounts Payable', 'Liability', 'Current Liability', None, 1, 'Credit'),
            ('2100', 'Accrued Expenses', 'Liability', 'Current Liability', None, 1, 'Credit'),
            ('2500', 'Long Term Debt', 'Liability', 'Long Term Liability', None, 1, 'Credit'),
            
            # Equity (3000-3999)
            ('3000', 'Common Stock', 'Equity', 'Equity', None, 1, 'Credit'),
            ('3100', 'Retained Earnings', 'Equity', 'Equity', None, 1, 'Credit'),
            
            # Revenue (4000-4999)
            ('4000', 'Sales Revenue', 'Revenue', 'Operating Revenue', None, 1, 'Credit'),
            ('4100', 'Service Revenue', 'Revenue', 'Operating Revenue', None, 1, 'Credit'),
            
            # Expenses (5000-9999)
            ('5000', 'Cost of Goods Sold', 'Expense', 'Direct Cost', None, 1, 'Debit'),
            ('5100', 'Direct Materials', 'Expense', 'Direct Cost', 15, 2, 'Debit'),
            ('5200', 'Direct Labor', 'Expense', 'Direct Cost', 15, 2, 'Debit'),
            ('5300', 'Manufacturing Overhead', 'Expense', 'Direct Cost', 15, 2, 'Debit'),
            ('6000', 'Selling Expenses', 'Expense', 'Operating Expense', None, 1, 'Debit'),
            ('7000', 'Administrative Expenses', 'Expense', 'Operating Expense', None, 1, 'Debit'),
        ]
        
        # Insert base accounts first
        for account in accounts:
            gl_data.append((
                account[0],  # account_number
                account[1],  # account_name
                account[2],  # account_type
                account[3],  # account_category
                account[4],  # parent_account_id
                account[5],  # hierarchy_level
                account[6],  # normal_balance
                'USD',
                'Standard',
                'Balance Sheet' if account[2] in ['Asset', 'Liability', 'Equity'] else 'Income Statement',
                account[2] == 'Expense',  # cost_center_required
                False,  # project_required
                True,   # reconciliation_required
                True
            ))
        
        cursor.executemany("""
            INSERT INTO gl_accounts (
                account_number, account_name, account_type, account_category,
                parent_account_id, hierarchy_level, normal_balance, currency,
                tax_category, financial_statement, cost_center_required,
                project_required, reconciliation_required, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, gl_data)
        
        # Add more detailed accounts
        cursor.execute("SELECT account_id, account_number FROM gl_accounts WHERE account_number IN ('1210', '1220', '1230', '5100', '5200', '5300')")
        parent_accounts = {row[1]: row[0] for row in cursor.fetchall()}
        
        # Add sub-accounts
        additional_accounts = []
        for i in range(100, min(SCALE_FACTORS['gl_accounts'], 500)):
            parent_num = random.choice(['1210', '5100', '5200', '5300'])
            parent_id = parent_accounts.get(parent_num)
            
            additional_accounts.append((
                f'{parent_num[:-1]}{i}',
                f'Sub-account {i} - {fake.catch_phrase()}',
                'Expense' if parent_num.startswith('5') else 'Asset',
                'Detail Account',
                parent_id,
                3,
                'Debit',
                'USD',
                'Standard',
                'Income Statement' if parent_num.startswith('5') else 'Balance Sheet',
                True,
                False,
                False,
                True
            ))
        
        if additional_accounts:
            cursor.executemany("""
                INSERT INTO gl_accounts (
                    account_number, account_name, account_type, account_category,
                    parent_account_id, hierarchy_level, normal_balance, currency,
                    tax_category, financial_statement, cost_center_required,
                    project_required, reconciliation_required, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, additional_accounts)
            
    def _populate_cost_elements(self, cursor):
        """Populate cost elements table"""
        print("  📊 Populating cost elements...")
        
        cost_elements_data = []
        element_types = ['Material', 'Labor', 'Overhead', 'Service', 'Energy']
        categories = ['Direct', 'Indirect', 'Fixed', 'Variable', 'Semi-Variable']
        
        for i in range(SCALE_FACTORS['cost_elements']):
            cost_elements_data.append((
                f'CE{i+1:05d}',
                f'Cost Element {i+1} - {fake.catch_phrase()}',
                random.choice(element_types),
                random.choice(categories),
                random.choice(['HR', 'KG', 'KWH', 'EA', 'M2']),
                round(random.uniform(1, 100), 4),
                round(random.uniform(0.9, 110), 4),
                round(random.uniform(1, 10), 2),
                random.choice(['Direct', 'Step-Down', 'Activity-Based']),
                random.choice(['Department', 'Product', 'Project']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO cost_elements (
                cost_element_code, cost_element_name, cost_element_type,
                cost_category, unit_of_measure, standard_rate, actual_rate,
                variance_allowed, allocation_method, planning_level, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, cost_elements_data)
        
    def _populate_profit_centers(self, cursor):
        """Populate profit centers table"""
        print("  📊 Populating profit centers...")
        
        # Get business unit IDs
        cursor.execute("SELECT business_unit_id FROM business_units LIMIT 50")
        bu_ids = [row[0] for row in cursor.fetchall()]
        
        pc_data = []
        segments = ['North America', 'Europe', 'Asia Pacific', 'Latin America']
        
        for i in range(SCALE_FACTORS['profit_centers']):
            pc_data.append((
                f'PC{i+1:05d}',
                f'Profit Center {i+1} - {random.choice(segments)}',
                random.choice(bu_ids) if bu_ids else None,
                fake.name(),
                round(random.uniform(1000000, 100000000), 2),
                round(random.uniform(100000, 10000000), 2),
                round(random.uniform(900000, 90000000), 2),
                'USD',
                random.choice(segments),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO profit_centers (
                profit_center_code, profit_center_name, business_unit_id,
                responsible_person, revenue_target, profit_target, cost_budget,
                currency, segment, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, pc_data)
        
    def _populate_contracts(self, cursor):
        """Populate all contract tables"""
        print("  📊 Populating contracts...")
        
        # Get vendor and customer IDs
        cursor.execute("SELECT vendor_id FROM vendors LIMIT 1000")
        vendor_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT customer_id FROM customers LIMIT 1000")
        customer_ids = [row[0] for row in cursor.fetchall()]
        
        # Purchase Contracts
        purchase_contracts = []
        for i in range(SCALE_FACTORS['purchase_contracts']):
            purchase_contracts.append((
                f'PC{datetime.datetime.now().year}{i+1:06d}',
                random.choice(['Material Supply', 'Service', 'Equipment', 'Maintenance']),
                random.choice(vendor_ids) if vendor_ids else None,
                round(random.uniform(10000, 5000000), 2),
                fake.date_between(start_date='-2y', end_date='now'),
                fake.date_between(start_date='+1d', end_date='+3y'),
                random.choice(['Net 30', 'Net 45', 'Net 60']),
                random.choice(['FOB', 'CIF', 'DDP', 'EXW']),
                'As per agreed specifications',
                'Standard penalty clauses apply',
                '90 days notice required',
                'Annual renewal option available',
                'Performance bond required',
                'Arbitration in case of disputes',
                'Approved',
                fake.name(),
                fake.name(),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO purchase_contracts (
                contract_number, contract_type, vendor_id, contract_value,
                contract_start_date, contract_end_date, payment_terms,
                delivery_terms, quality_specifications, penalty_clauses,
                termination_conditions, renewal_options, performance_guarantees,
                dispute_resolution, approval_status, approved_by, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, purchase_contracts)
        
        # Sales Contracts
        sales_contracts = []
        for i in range(SCALE_FACTORS['sales_contracts']):
            sales_contracts.append((
                f'SC{datetime.datetime.now().year}{i+1:06d}',
                random.choice(['Product Supply', 'Service', 'Maintenance', 'Project']),
                random.choice(customer_ids) if customer_ids else None,
                round(random.uniform(50000, 10000000), 2),
                fake.date_between(start_date='-2y', end_date='now'),
                fake.date_between(start_date='+1d', end_date='+3y'),
                random.choice(['Net 30', 'Net 45', 'Net 60']),
                random.choice(['FOB', 'CIF', 'DDP']),
                '99.5% uptime guarantee',
                'Revenue sharing model',
                'Standard penalty clauses',
                '60 days notice',
                'Automatic renewal',
                '1 year warranty',
                'Approved',
                fake.name(),
                fake.name(),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO sales_contracts (
                contract_number, contract_type, customer_id, contract_value,
                contract_start_date, contract_end_date, payment_terms,
                delivery_terms, service_level_agreements, performance_incentives,
                penalty_clauses, termination_conditions, renewal_options,
                warranty_provisions, approval_status, approved_by, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, sales_contracts)
        
        # Service Contracts
        service_contracts = []
        for i in range(SCALE_FACTORS['service_contracts']):
            service_contracts.append((
                f'SVC{datetime.datetime.now().year}{i+1:06d}',
                random.choice(['Maintenance', 'IT Support', 'Consulting', 'Facility Management']),
                random.choice(vendor_ids) if vendor_ids else None,
                round(random.uniform(5000, 500000), 2),
                fake.date_between(start_date='-2y', end_date='now'),
                fake.date_between(start_date='+1d', end_date='+2y'),
                'Comprehensive service coverage',
                'Response time, Resolution time, Uptime',
                random.choice(['4 hours', '8 hours', '24 hours']),
                random.choice(['99%', '99.5%', '99.9%']),
                'Weekly, Monthly, Quarterly',
                'Defined escalation matrix',
                'Monthly billing',
                'ISO standards compliance',
                'Approved',
                fake.name(),
                fake.name(),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO service_contracts (
                contract_number, service_type, service_provider_id, contract_value,
                contract_start_date, contract_end_date, service_scope,
                performance_metrics, response_time_requirements,
                availability_requirements, maintenance_schedules,
                escalation_procedures, billing_arrangements, quality_standards,
                approval_status, approved_by, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, service_contracts)
        
    def _populate_projects(self, cursor):
        """Populate projects table"""
        print("  📊 Populating projects...")
        
        # Get employee and department IDs
        cursor.execute("SELECT employee_id FROM employees WHERE role_level = 'Manager' LIMIT 500")
        manager_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT department_id FROM departments LIMIT 200")
        dept_ids = [row[0] for row in cursor.fetchall()]
        
        projects_data = []
        project_types = ['Capital', 'IT', 'Process Improvement', 'R&D', 'Infrastructure']
        statuses = ['Planning', 'In Progress', 'On Hold', 'Completed', 'Cancelled']
        
        for i in range(SCALE_FACTORS['projects']):
            start_date = fake.date_between(start_date='-2y', end_date='+6m')
            planned_end = fake.date_between(start_date=start_date, end_date='+2y')
            status = random.choice(statuses)
            
            projects_data.append((
                f'PRJ{datetime.datetime.now().year}{i+1:05d}',
                f'Project {fake.catch_phrase()}',
                random.choice(project_types),
                status,
                random.choice(manager_ids) if manager_ids else None,
                random.choice(dept_ids) if dept_ids else None,
                start_date,
                planned_end,
                planned_end if status == 'Completed' else None,
                round(random.uniform(50000, 5000000), 2),
                round(random.uniform(0, 4500000), 2) if status in ['In Progress', 'Completed'] else 0,
                fake.text(max_nb_chars=200),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                'Low to Medium risk',
                fake.text(max_nb_chars=100),
                'Approved' if status != 'Planning' else 'Pending',
                fake.name() if status != 'Planning' else None,
                fake.name(),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO projects (
                project_code, project_name, project_type, project_status,
                project_manager_id, department_id, start_date, planned_end_date,
                actual_end_date, budget_allocated, budget_consumed, project_scope,
                deliverables, milestones, risk_assessment, stakeholders,
                approval_status, approved_by, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, projects_data)
        
    def _populate_purchase_orders(self, cursor):
        """Populate purchase orders and lines"""
        print("  📊 Populating purchase orders...")
        
        # Get vendor and material IDs
        cursor.execute("SELECT vendor_id FROM vendors LIMIT 2000")
        vendor_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT material_id FROM materials WHERE material_type IN ('Raw Material', 'Semi-Finished') LIMIT 5000")
        material_ids = [row[0] for row in cursor.fetchall()]
        
        # Get cost center and GL account IDs
        cursor.execute("SELECT cost_center_id FROM cost_centers LIMIT 500")
        cc_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT account_id FROM gl_accounts WHERE account_type = 'Expense' LIMIT 100")
        gl_ids = [row[0] for row in cursor.fetchall()]
        
        po_headers = []
        po_lines = []
        
        for i in range(SCALE_FACTORS['purchase_orders']):
            po_date = fake.date_between(start_date='-1y', end_date='now')
            vendor_id = random.choice(vendor_ids) if vendor_ids else None
            
            subtotal = 0
            num_lines = random.randint(1, 10)
            
            # Create PO header
            po_number = f'PO{datetime.datetime.now().year}{i+1:08d}'
            
            # Create lines first to calculate total
            for line_num in range(num_lines):
                material_id = random.choice(material_ids) if material_ids else None
                quantity = round(random.uniform(10, 1000), 4)
                unit_price = round(random.uniform(1, 500), 4)
                line_amount = round(quantity * unit_price, 2)
                subtotal += line_amount
                
                po_lines.append((
                    i + 1,  # po_header_id
                    line_num + 1,
                    material_id,
                    quantity,
                    random.choice(['EA', 'KG', 'L', 'M']),
                    unit_price,
                    line_amount,
                    round(line_amount * 0.08, 2),  # tax
                    po_date + datetime.timedelta(days=random.randint(7, 30)),
                    random.choice(cc_ids) if cc_ids else None,
                    random.choice(gl_ids) if gl_ids else None,
                    None  # project_id
                ))
            
            tax_amount = round(subtotal * 0.08, 2)
            freight_amount = round(subtotal * 0.02, 2)
            discount_amount = round(subtotal * random.uniform(0, 0.05), 2)
            net_amount = subtotal + tax_amount + freight_amount - discount_amount
            
            po_headers.append((
                po_number,
                random.choice(['Standard', 'Blanket', 'Contract']),
                vendor_id,
                po_date,
                po_date + datetime.timedelta(days=random.randint(7, 45)),
                random.choice(['Net 30', 'Net 45', 'Net 60']),
                'USD',
                1.0,
                subtotal,
                tax_amount,
                freight_amount,
                discount_amount,
                net_amount,
                random.choice(['Draft', 'Approved', 'Sent', 'Received']),
                fake.name() if random.random() > 0.3 else None,
                fake.address(),
                fake.address(),
                fake.name(),
                True
            ))
        
        # Insert headers first
        cursor.executemany("""
            INSERT INTO purchase_order_header (
                po_number, po_type, vendor_id, po_date, delivery_date,
                payment_terms, currency, exchange_rate, total_amount,
                tax_amount, freight_amount, discount_amount, net_amount,
                approval_status, approved_by, ship_to_address, bill_to_address,
                created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, po_headers)
        
        # Insert lines
        batch_size = 10000
        for i in range(0, len(po_lines), batch_size):
            batch = po_lines[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO purchase_order_line (
                    po_header_id, line_number, material_id, quantity,
                    unit_of_measure, unit_price, line_amount, tax_amount,
                    delivery_date, cost_center_id, gl_account_id, project_id
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_sales_orders(self, cursor):
        """Populate sales orders and lines"""
        print("  📊 Populating sales orders...")
        
        # Get customer and material IDs
        cursor.execute("SELECT customer_id FROM customers LIMIT 2000")
        customer_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT material_id FROM materials WHERE material_type = 'Finished Good' LIMIT 5000")
        material_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT employee_id FROM employees WHERE role_type = 'Sales Representative' LIMIT 200")
        sales_rep_ids = [row[0] for row in cursor.fetchall()]
        
        so_headers = []
        so_lines = []
        
        for i in range(SCALE_FACTORS['sales_orders']):
            so_date = fake.date_between(start_date='-1y', end_date='now')
            customer_id = random.choice(customer_ids) if customer_ids else None
            
            subtotal = 0
            num_lines = random.randint(1, 15)
            
            # Create SO header
            so_number = f'SO{datetime.datetime.now().year}{i+1:08d}'
            
            # Create lines
            for line_num in range(num_lines):
                material_id = random.choice(material_ids) if material_ids else None
                quantity = round(random.uniform(10, 5000), 4)
                unit_price = round(random.uniform(10, 1000), 4)
                discount_pct = round(random.uniform(0, 15), 2)
                line_amount = round(quantity * unit_price * (1 - discount_pct/100), 2)
                subtotal += line_amount
                
                so_lines.append((
                    i + 1,  # so_header_id
                    line_num + 1,
                    material_id,
                    quantity,
                    random.choice(['EA', 'BOX', 'CASE', 'PC']),
                    unit_price,
                    line_amount,
                    round(line_amount * 0.08, 2),  # tax
                    discount_pct,
                    so_date + datetime.timedelta(days=random.randint(1, 30)),
                    random.choice(['Open', 'Partially Shipped', 'Shipped', 'Closed'])
                ))
            
            tax_amount = round(subtotal * 0.08, 2)
            freight_amount = round(subtotal * 0.03, 2)
            discount_amount = round(subtotal * random.uniform(0, 0.05), 2)
            net_amount = subtotal + tax_amount + freight_amount - discount_amount
            
            so_headers.append((
                so_number,
                random.choice(['Standard', 'Rush', 'Export']),
                customer_id,
                so_date,
                so_date + datetime.timedelta(days=random.randint(1, 30)),
                so_date + datetime.timedelta(days=random.randint(2, 35)),
                random.choice(['Net 30', 'Net 45', 'Net 60', 'COD']),
                'USD',
                1.0,
                subtotal,
                tax_amount,
                freight_amount,
                discount_amount,
                net_amount,
                random.choice(['Draft', 'Confirmed', 'In Process', 'Shipped', 'Closed']),
                fake.address(),
                fake.address(),
                random.choice(sales_rep_ids) if sales_rep_ids else None,
                fake.name(),
                True
            ))
        
        # Insert headers
        cursor.executemany("""
            INSERT INTO sales_order_header (
                so_number, so_type, customer_id, so_date, requested_delivery_date,
                promised_delivery_date, payment_terms, currency, exchange_rate,
                total_amount, tax_amount, freight_amount, discount_amount,
                net_amount, order_status, ship_to_address, bill_to_address,
                sales_rep_id, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, so_headers)
        
        # Insert lines
        batch_size = 10000
        for i in range(0, len(so_lines), batch_size):
            batch = so_lines[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO sales_order_line (
                    so_header_id, line_number, material_id, quantity,
                    unit_of_measure, unit_price, line_amount, tax_amount,
                    discount_percentage, delivery_date, line_status
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_invoices(self, cursor):
        """Populate invoices"""
        print("  📊 Populating invoices...")
        
        # Get vendor, customer, material IDs
        cursor.execute("SELECT vendor_id FROM vendors LIMIT 1000")
        vendor_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT customer_id FROM customers LIMIT 1000")
        customer_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT material_id FROM materials LIMIT 5000")
        material_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT cost_center_id FROM cost_centers LIMIT 500")
        cc_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT account_id FROM gl_accounts WHERE account_type IN ('Asset', 'Expense') LIMIT 200")
        gl_ids = [row[0] for row in cursor.fetchall()]
        
        invoice_headers = []
        invoice_lines = []
        
        for i in range(SCALE_FACTORS['invoices']):
            invoice_date = fake.date_between(start_date='-1y', end_date='now')
            invoice_type = random.choice(['Vendor', 'Customer'])
            
            if invoice_type == 'Vendor':
                vendor_id = random.choice(vendor_ids) if vendor_ids else None
                customer_id = None
            else:
                vendor_id = None
                customer_id = random.choice(customer_ids) if customer_ids else None
            
            subtotal = 0
            num_lines = random.randint(1, 8)
            
            # Create invoice header
            invoice_number = f'INV{datetime.datetime.now().year}{i+1:08d}'
            
            # Create lines
            for line_num in range(num_lines):
                material_id = random.choice(material_ids) if material_ids else None
                quantity = round(random.uniform(1, 1000), 4)
                unit_price = round(random.uniform(10, 500), 4)
                line_amount = round(quantity * unit_price, 2)
                subtotal += line_amount
                
                invoice_lines.append((
                    i + 1,  # invoice_id
                    line_num + 1,
                    material_id,
                    quantity,
                    random.choice(['EA', 'KG', 'L', 'BOX']),
                    unit_price,
                    line_amount,
                    round(line_amount * 0.08, 2),
                    random.choice(gl_ids) if gl_ids else None,
                    random.choice(cc_ids) if cc_ids else None
                ))
            
            tax_amount = round(subtotal * 0.08, 2)
            freight_amount = round(subtotal * 0.02, 2)
            discount_amount = round(subtotal * random.uniform(0, 0.03), 2)
            net_amount = subtotal + tax_amount + freight_amount - discount_amount
            
            invoice_headers.append((
                invoice_number,
                invoice_type,
                vendor_id,
                customer_id,
                invoice_date,
                invoice_date + datetime.timedelta(days=30),
                'Net 30',
                'USD',
                1.0,
                subtotal,
                tax_amount,
                freight_amount,
                discount_amount,
                net_amount,
                random.choice(['Draft', 'Posted', 'Paid', 'Overdue']),
                f'PO{random.randint(10000, 99999)}' if invoice_type == 'Vendor' else None,
                f'SO{random.randint(10000, 99999)}' if invoice_type == 'Customer' else None,
                fake.name(),
                True
            ))
        
        # Insert headers
        batch_size = 10000
        for i in range(0, len(invoice_headers), batch_size):
            batch = invoice_headers[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO invoice_header (
                    invoice_number, invoice_type, vendor_id, customer_id,
                    invoice_date, due_date, payment_terms, currency,
                    exchange_rate, total_amount, tax_amount, freight_amount,
                    discount_amount, net_amount, payment_status, po_reference,
                    so_reference, created_by, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
        
        # Insert lines
        for i in range(0, len(invoice_lines), batch_size):
            batch = invoice_lines[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO invoice_line (
                    invoice_id, line_number, material_id, quantity,
                    unit_of_measure, unit_price, line_amount, tax_amount,
                    gl_account_id, cost_center_id
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_payments(self, cursor):
        """Populate payment records"""
        print("  📊 Populating payment records...")
        
        # Get invoice, vendor, customer IDs
        cursor.execute("SELECT invoice_id, vendor_id, customer_id, net_amount FROM invoice_header WHERE payment_status = 'Posted' LIMIT 50000")
        invoice_data = cursor.fetchall()
        
        payments_data = []
        payment_methods = ['Check', 'Wire Transfer', 'ACH', 'Credit Card', 'Cash']
        
        for i in range(min(SCALE_FACTORS['payment_records'], len(invoice_data))):
            invoice_id, vendor_id, customer_id, invoice_amount = invoice_data[i]
            payment_date = fake.date_between(start_date='-6m', end_date='now')
            
            payments_data.append((
                f'PMT{datetime.datetime.now().year}{i+1:08d}',
                'Vendor Payment' if vendor_id else 'Customer Payment',
                random.choice(payment_methods),
                vendor_id,
                customer_id,
                invoice_id,
                invoice_amount,
                payment_date,
                payment_date - datetime.timedelta(days=30),
                'USD',
                1.0,
                f'BANK{random.randint(1000, 9999)}',
                f'REF{random.randint(100000, 999999)}',
                'Paid',
                payment_date + datetime.timedelta(days=random.randint(1, 5)),
                fake.name(),
                True
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(payments_data), batch_size):
            batch = payments_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO payment_records (
                    payment_number, payment_type, payment_method, vendor_id,
                    customer_id, invoice_id, payment_amount, payment_date,
                    due_date, currency, exchange_rate, bank_account,
                    reference_number, payment_status, cleared_date,
                    created_by, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_shipments(self, cursor):
        """Populate shipment headers and lines"""
        print("  📊 Populating shipments...")
        
        # Get carrier and material IDs
        cursor.execute("SELECT carrier_id FROM freight_carriers LIMIT 200")
        carrier_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT material_id FROM materials LIMIT 5000")
        material_ids = [row[0] for row in cursor.fetchall()]
        
        shipment_headers = []
        shipment_lines = []
        
        for i in range(SCALE_FACTORS['shipment_headers']):
            ship_date = fake.date_between(start_date='-6m', end_date='now')
            
            # Create shipment header
            shipment_number = f'SHP{datetime.datetime.now().year}{i+1:08d}'
            
            num_lines = random.randint(1, 20)
            total_weight = 0
            total_volume = 0
            
            # Create lines
            for line_num in range(num_lines):
                material_id = random.choice(material_ids) if material_ids else None
                quantity = round(random.uniform(10, 1000), 4)
                weight = round(random.uniform(0.1, 50), 4)
                volume = round(random.uniform(0.01, 5), 4)
                
                total_weight += weight * quantity
                total_volume += volume * quantity
                
                shipment_lines.append((
                    i + 1,  # shipment_id
                    line_num + 1,
                    f'SO{random.randint(100000, 999999)}',
                    f'PO{random.randint(100000, 999999)}' if random.random() > 0.5 else None,
                    material_id,
                    quantity,
                    random.choice(['EA', 'BOX', 'PALLET', 'CASE']),
                    weight,
                    volume,
                    random.choice(['Box', 'Pallet', 'Container', 'Bulk'])
                ))
            
            status = random.choice(['Preparing', 'In Transit', 'Delivered', 'Exception'])
            
            shipment_headers.append((
                shipment_number,
                random.choice(['Outbound', 'Inbound', 'Transfer']),
                random.choice(carrier_ids) if carrier_ids else None,
                f'TRK{fake.numerify("############")}',
                ship_date,
                ship_date + datetime.timedelta(days=random.randint(1, 7)),
                ship_date + datetime.timedelta(days=random.randint(1, 8)) if status == 'Delivered' else None,
                fake.address(),
                fake.address(),
                round(random.uniform(100, 5000), 2),
                round(total_weight * 100, 2),  # insurance based on weight
                status,
                'Handle with care' if random.random() > 0.8 else None,
                f'POD{random.randint(10000, 99999)}' if status == 'Delivered' else None,
                fake.name(),
                True
            ))
        
        # Insert headers
        cursor.executemany("""
            INSERT INTO shipment_headers (
                shipment_number, shipment_type, carrier_id, tracking_number,
                ship_date, expected_delivery_date, actual_delivery_date,
                origin_location, destination_location, shipping_cost,
                insurance_value, shipment_status, special_instructions,
                proof_of_delivery, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, shipment_headers)
        
        # Insert lines
        batch_size = 10000
        for i in range(0, len(shipment_lines), batch_size):
            batch = shipment_lines[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO shipment_lines (
                    shipment_id, line_number, so_reference, po_reference,
                    material_id, quantity, unit_of_measure, weight,
                    volume, packaging_type
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_permits_licenses(self, cursor):
        """Populate permits and licenses"""
        print("  📊 Populating permits and licenses...")
        
        # Get plant IDs
        cursor.execute("SELECT plant_id FROM plants")
        plant_ids = [row[0] for row in cursor.fetchall()]
        
        permits_data = []
        permit_types = [
            'Operating Permit', 'Environmental Permit', 'Building Permit',
            'Fire Safety Certificate', 'Health Permit', 'Import License',
            'Export License', 'Hazmat Handling', 'Waste Disposal'
        ]
        
        for i in range(SCALE_FACTORS['permits_licenses']):
            issue_date = fake.date_between(start_date='-5y', end_date='now')
            
            permits_data.append((
                f'PERMIT{datetime.datetime.now().year}{i+1:06d}',
                random.choice(permit_types),
                fake.company() + ' Regulatory Agency',
                f'{random.choice(permit_types)} for manufacturing operations',
                issue_date,
                issue_date + datetime.timedelta(days=random.randint(365, 1095)),
                issue_date + datetime.timedelta(days=random.randint(300, 1000)),
                random.choice(['Active', 'Expired', 'Renewal Pending']),
                'Maintain compliance with all regulations',
                random.choice(['Annual', 'Semi-Annual', 'Quarterly']) + ' inspection required',
                round(random.uniform(500, 50000), 2),
                fake.name(),
                f'Document Server/Permits/{random.choice(permit_types)}/Current',
                'Submit renewal application 90 days before expiry',
                random.choice(plant_ids) if plant_ids else None,
                fake.name(),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO permits_licenses (
                permit_number, permit_type, issuing_authority, permit_description,
                issue_date, expiry_date, renewal_date, permit_status,
                compliance_requirements, inspection_requirements, fees_paid,
                responsible_person, documentation_location, renewal_process,
                plant_id, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, permits_data)
        
    def _populate_audit_records(self, cursor):
        """Populate audit records"""
        print("  📊 Populating audit records...")
        
        # Get department IDs
        cursor.execute("SELECT department_id FROM departments LIMIT 200")
        dept_ids = [row[0] for row in cursor.fetchall()]
        
        audit_data = []
        audit_types = [
            'Financial', 'Quality', 'Safety', 'Environmental',
            'IT Security', 'Process', 'Compliance', 'Supplier'
        ]
        
        for i in range(SCALE_FACTORS['audit_records']):
            audit_date = fake.date_between(start_date='-2y', end_date='now')
            
            audit_data.append((
                f'AUDIT{datetime.datetime.now().year}{i+1:05d}',
                random.choice(audit_types),
                f'{random.choice(audit_types)} audit scope and objectives',
                fake.name() + ', ' + random.choice(['CPA', 'CIA', 'CISA', 'Lead Auditor']),
                audit_date,
                random.randint(1, 5),  # duration days
                fake.text(max_nb_chars=300),
                fake.text(max_nb_chars=200),
                fake.text(max_nb_chars=200) if random.random() > 0.3 else None,
                random.choice(['Satisfactory', 'Needs Improvement', 'Unsatisfactory']),
                random.choice(['Compliant', 'Minor Non-Conformities', 'Major Non-Conformities']),
                random.random() > 0.4,
                audit_date + datetime.timedelta(days=random.randint(30, 180)) if random.random() > 0.4 else None,
                f'Document Server/Audits/{random.choice(audit_types)}/{audit_date.year}',
                random.choice(dept_ids) if dept_ids else None,
                fake.name(),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO audit_records (
                audit_number, audit_type, audit_scope, auditor_name,
                audit_date, audit_duration, findings, recommendations,
                corrective_actions, audit_rating, compliance_status,
                follow_up_required, follow_up_date, audit_report_location,
                department_id, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, audit_data)
        
    def _populate_calibration_records(self, cursor):
        """Populate calibration records"""
        print("  📊 Populating calibration records...")
        
        # Get laboratory IDs
        cursor.execute("SELECT laboratory_id FROM testing_laboratories LIMIT 50")
        lab_ids = [row[0] for row in cursor.fetchall()]
        
        calibration_data = []
        equipment_types = [
            'Pressure Gauge', 'Temperature Sensor', 'Flow Meter',
            'Weight Scale', 'Dimension Gauge', 'Torque Wrench',
            'Multimeter', 'Oscilloscope', 'pH Meter'
        ]
        
        for i in range(SCALE_FACTORS['calibration_records']):
            cal_date = fake.date_between(start_date='-2y', end_date='now')
            
            calibration_data.append((
                f'CAL{datetime.datetime.now().year}{i+1:06d}',
                f'EQ{random.randint(10000, 99999)}',
                random.choice(equipment_types) + f' #{random.randint(100, 999)}',
                cal_date,
                cal_date + datetime.timedelta(days=random.randint(90, 365)),
                random.choice(['NIST Traceable', 'ISO 17025', 'Manufacturer Standard']),
                f'Standard {random.randint(1000, 9999)}',
                fake.name(),
                'Within specifications',
                round(random.uniform(0.99, 1.01), 6),
                True,
                f'CERT{random.randint(100000, 999999)}',
                round(random.uniform(100, 2000), 2),
                'Passed',
                random.choice(lab_ids) if lab_ids else None,
                None,
                fake.name(),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO calibration_records (
                calibration_number, equipment_id, equipment_name, calibration_date,
                next_calibration_date, calibration_method, calibration_standard,
                calibration_technician, calibration_results, accuracy_achieved,
                tolerance_met, certificate_number, calibration_cost,
                calibration_status, laboratory_id, remarks, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, calibration_data)
        
    def _populate_training_records(self, cursor):
        """Populate training records"""
        print("  📊 Populating training records...")
        
        # Get employee IDs
        cursor.execute("SELECT employee_id FROM employees LIMIT 10000")
        employee_ids = [row[0] for row in cursor.fetchall()]
        
        training_data = []
        training_programs = [
            'Safety Orientation', 'Quality Standards', 'Equipment Operation',
            'Leadership Development', 'Technical Skills', 'Compliance Training',
            'Software Training', 'Process Improvement', 'Emergency Response'
        ]
        
        for i in range(SCALE_FACTORS['training_records']):
            training_date = fake.date_between(start_date='-2y', end_date='now')
            
            training_data.append((
                f'TRN{datetime.datetime.now().year}{i+1:06d}',
                random.choice(employee_ids) if employee_ids else None,
                random.choice(training_programs),
                random.choice(['Classroom', 'Online', 'On-the-Job', 'Workshop']),
                fake.name() + ', ' + random.choice(['Instructor', 'SME', 'External Trainer']),
                training_date,
                random.randint(1, 40),  # hours
                random.choice(['Training Room 1', 'Online Platform', 'Production Floor']),
                'Course materials, videos, handouts',
                round(random.uniform(70, 100), 2) if random.random() > 0.2 else None,
                random.random() > 0.3,
                f'CERT{random.randint(100000, 999999)}' if random.random() > 0.3 else None,
                training_date + datetime.timedelta(days=random.randint(365, 1095)) if random.random() > 0.5 else None,
                round(random.uniform(0, 500), 2),
                fake.name(),
                True
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(training_data), batch_size):
            batch = training_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO training_records (
                    training_number, employee_id, training_program, training_type,
                    trainer_name, training_date, training_duration, training_location,
                    training_materials, assessment_score, certification_achieved,
                    certificate_number, expiry_date, training_cost, created_by, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_components(self, cursor):
        """Populate components table"""
        print("  📊 Populating components...")
        
        # Get vendor IDs
        cursor.execute("SELECT vendor_id FROM vendors LIMIT 1000")
        vendor_ids = [row[0] for row in cursor.fetchall()]
        
        components_data = []
        component_types = ['Electronic', 'Mechanical', 'Hydraulic', 'Pneumatic', 'Electrical']
        categories = ['Critical', 'Standard', 'Consumable', 'Spare', 'Assembly']
        
        for i in range(SCALE_FACTORS['components']):
            components_data.append((
                f'COMP{i+1:08d}',
                fake.catch_phrase() + ' Component',
                random.choice(component_types),
                random.choice(categories),
                fake.company(),
                f'Model-{random.randint(1000, 9999)}',
                f'PN-{random.randint(100000, 999999)}',
                fake.uuid4()[:20],
                fake.text(max_nb_chars=200),
                random.choice(['Steel', 'Aluminum', 'Plastic', 'Composite', 'Electronic']),
                f'{random.randint(10, 500)}x{random.randint(10, 500)}x{random.randint(10, 500)}mm',
                round(random.uniform(0.01, 50), 6),
                round(random.uniform(1, 1000), 4),
                random.choice(vendor_ids) if vendor_ids else None,
                random.randint(1, 90),
                random.randint(0, 730),
                random.choice(['Cool, dry place', 'Temperature controlled', 'Standard warehouse']),
                random.choice(['A', 'B', 'C']),
                random.choice(['RoHS', 'REACH', 'None']),
                True
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(components_data), batch_size):
            batch = components_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO components (
                    component_number, component_name, component_type, component_category,
                    manufacturer, model_number, part_number, serial_number, specifications,
                    material_composition, dimensions, weight, cost, vendor_id, lead_time,
                    shelf_life, storage_requirements, quality_grade, environmental_rating,
                    is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_machines(self, cursor):
        """Populate machines table"""
        print("  📊 Populating machines...")
        
        # Get production line IDs
        cursor.execute("SELECT line_id FROM production_lines LIMIT 500")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        machines_data = []
        machine_types = ['CNC', 'Lathe', 'Press', 'Drill', 'Grinder', 'Welder', 'Robot', 'Conveyor']
        categories = ['Production', 'Assembly', 'Testing', 'Packaging', 'Material Handling']
        
        for i in range(SCALE_FACTORS['machines']):
            machines_data.append((
                f'MACH{i+1:06d}',
                f'{random.choice(machine_types)} Machine {i+1}',
                random.choice(machine_types),
                random.choice(categories),
                random.choice(line_ids) if line_ids else None,
                fake.company() + ' Manufacturing',
                f'Model-{random.randint(1000, 9999)}-{fake.lexify("???").upper()}',
                fake.uuid4()[:20],
                fake.date_between(start_date='-10y', end_date='-1y'),
                fake.date_between(start_date='-9y', end_date='-11m'),
                round(random.uniform(100, 10000), 4),
                round(random.uniform(5, 500), 2),
                random.choice(['220V', '380V', '440V']),
                round(random.uniform(0, 10), 2),
                f'{random.randint(-10, 50)} to {random.randint(60, 200)}°C',
                round(random.uniform(10, 100), 2),
                round(random.uniform(1, 5), 2),
                round(random.uniform(500, 10000), 2),
                random.choice(['Weekly', 'Monthly', 'Quarterly']),
                'Emergency stop, Light curtains, Interlocks',
                random.choice(['PLC', 'CNC', 'DCS', 'Manual']),
                random.choice(['Full', 'Semi', 'Manual']),
                random.choice(['A', 'B', 'C', 'D']),
                random.choice(['Low', 'Medium', 'High']),
                True
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(machines_data), batch_size):
            batch = machines_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO machines (
                    machine_number, machine_name, machine_type, machine_category,
                    production_line_id, manufacturer, model_number, serial_number,
                    installation_date, commissioning_date, capacity, power_rating,
                    voltage_rating, operating_pressure, operating_temperature_range,
                    floor_space, height, weight, maintenance_schedule, safety_features,
                    control_system, automation_level, energy_efficiency_rating,
                    environmental_impact_rating, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_bill_of_materials(self, cursor):
        """Populate bill of materials and BOM items"""
        print("  📊 Populating bill of materials...")
        
        # Get material IDs
        cursor.execute("SELECT material_id FROM materials WHERE material_type = 'Finished Good' LIMIT 5000")
        parent_material_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT material_id FROM materials WHERE material_type IN ('Raw Material', 'Semi-Finished') LIMIT 10000")
        component_material_ids = [row[0] for row in cursor.fetchall()]
        
        bom_headers = []
        bom_items = []
        
        bom_count = min(len(parent_material_ids), 10000)  # Limit BOMs
        
        for i in range(bom_count):
            parent_id = parent_material_ids[i]
            effective_date = fake.date_between(start_date='-2y', end_date='now')
            
            bom_number = f'BOM{i+1:08d}'
            
            bom_headers.append((
                bom_number,
                parent_id,
                1.0,  # parent quantity
                'Active',
                effective_date,
                None,  # expiry_date
                random.choice(['Production', 'Engineering', 'Planning']),
                fake.name(),
                True
            ))
            
            # Create BOM items (components)
            num_components = random.randint(3, 15)
            for j in range(num_components):
                bom_items.append((
                    i + 1,  # bom_id
                    random.choice(component_material_ids),
                    round(random.uniform(0.1, 10), 4),
                    random.choice(['EA', 'KG', 'L', 'M']),
                    round(random.uniform(1, 5), 2),  # scrap %
                    f'{(j+1)*10}',  # operation number
                    random.randint(0, 30)  # lead time offset
                ))
        
        # Insert BOM headers
        cursor.executemany("""
            INSERT INTO bill_of_materials (
                bom_number, parent_material_id, parent_quantity, bom_status,
                effective_date, expiry_date, bom_type, created_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, bom_headers)
        
        # Insert BOM items
        batch_size = 10000
        for i in range(0, len(bom_items), batch_size):
            batch = bom_items[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO bom_items (
                    bom_id, component_material_id, component_quantity,
                    unit_of_measure, scrap_percentage, operation_number,
                    lead_time_offset
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_inventory_locations(self, cursor):
        """Populate inventory locations"""
        print("  📊 Populating inventory locations...")
        
        # Get plant IDs
        cursor.execute("SELECT plant_id FROM plants")
        plant_ids = [row[0] for row in cursor.fetchall()]
        
        locations_data = []
        location_types = ['Raw Material', 'WIP', 'Finished Goods', 'MRO', 'Quarantine']
        
        for i in range(SCALE_FACTORS['inventory_locations']):
            zone = chr(65 + (i % 26))  # A-Z
            
            locations_data.append((
                f'LOC-{zone}{i+1:05d}',
                f'Location {zone}-{i+1:05d}',
                random.choice(location_types),
                random.randint(1, 10),  # warehouse_id
                random.choice(plant_ids) if plant_ids else None,
                zone,
                f'{random.randint(1, 99):02d}',
                f'{random.randint(1, 20)}',
                f'{random.randint(1, 100):03d}',
                round(random.uniform(100, 10000), 4),
                random.choice(['KG', 'EA', 'M3']),
                random.random() > 0.8,
                random.random() > 0.9,
                random.random() > 0.95,
                random.choice(['Open', 'Restricted', 'Controlled']),
                True
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(locations_data), batch_size):
            batch = locations_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO inventory_locations (
                    location_code, location_name, location_type, warehouse_id,
                    plant_id, zone, aisle, rack, bin, capacity, capacity_unit,
                    temperature_controlled, humidity_controlled, hazmat_certified,
                    security_level, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_stock_on_hand(self, cursor):
        """Populate stock on hand"""
        print("  📊 Populating stock on hand...")
        
        # Get material and location IDs
        cursor.execute("SELECT material_id FROM materials LIMIT 10000")
        material_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT location_id FROM inventory_locations LIMIT 2000")
        location_ids = [row[0] for row in cursor.fetchall()]
        
        stock_data = []
        
        # Create stock records
        for _ in range(50000):  # 50k stock records
            stock_data.append((
                random.choice(material_ids),
                random.choice(location_ids),
                f'BATCH{random.randint(100000, 999999)}',
                round(random.uniform(1, 10000), 4),
                random.choice(['EA', 'KG', 'L', 'BOX']),
                random.choice(['Released', 'Blocked', 'Quality Inspection']),
                fake.date_between(start_date='+30d', end_date='+2y') if random.random() > 0.7 else None,
                fake.date_between(start_date='-30d', end_date='now'),
                round(random.uniform(100, 100000), 2)
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(stock_data), batch_size):
            batch = stock_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO stock_on_hand (
                    material_id, location_id, batch_number, quantity,
                    unit_of_measure, quality_status, expiry_date,
                    last_movement_date, value
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_document_management(self, cursor):
        """Populate document types and documents"""
        print("  📊 Populating document management...")
        
        # Document types
        doc_types = [
            ('QMS', 'Quality Manual', 'Quality', 10, True),
            ('SOP', 'Standard Operating Procedure', 'Operations', 5, True),
            ('WI', 'Work Instruction', 'Operations', 3, True),
            ('FORM', 'Form/Template', 'Administrative', 5, False),
            ('SPEC', 'Specification', 'Technical', 10, True),
            ('DWG', 'Drawing', 'Technical', 10, True),
            ('REP', 'Report', 'Administrative', 7, False),
            ('POL', 'Policy', 'Management', 10, True),
            ('CERT', 'Certificate', 'Quality', 5, False),
            ('MAN', 'Manual', 'Technical', 10, False)
        ]
        
        cursor.executemany("""
            INSERT INTO document_types (
                document_type_code, document_type_name, document_category,
                retention_period, approval_required, is_active
            ) VALUES (%s, %s, %s, %s, %s, TRUE)
        """, doc_types)
        
        # Get document type IDs
        cursor.execute("SELECT document_type_id FROM document_types")
        doc_type_ids = [row[0] for row in cursor.fetchall()]
        
        # Get department IDs
        cursor.execute("SELECT department_id FROM departments LIMIT 100")
        dept_ids = [row[0] for row in cursor.fetchall()]
        
        # Documents
        documents_data = []
        for i in range(SCALE_FACTORS['documents']):
            documents_data.append((
                f'DOC{datetime.datetime.now().year}{i+1:08d}',
                fake.catch_phrase() + ' Document',
                random.choice(doc_type_ids),
                fake.text(max_nb_chars=200),
                f'{random.randint(1, 9)}.{random.randint(0, 9)}',
                f'/documents/{random.randint(2020, 2024)}/{random.randint(1, 12):02d}/doc_{i+1}.pdf',
                random.randint(100, 10000),  # KB
                'application/pdf',
                fake.name(),
                fake.date_between(start_date='-3y', end_date='now'),
                fake.date_between(start_date='-30d', end_date='now'),
                random.choice(['Draft', 'Approved', 'Obsolete']),
                fake.name() if random.random() > 0.3 else None,
                random.choice(dept_ids) if dept_ids else None,
                'manufacturing, process, quality',
                True
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(documents_data), batch_size):
            batch = documents_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO documents (
                    document_number, document_name, document_type_id,
                    document_description, version, file_location, file_size,
                    mime_type, author, creation_date, last_modified_date,
                    approval_status, approved_by, department_id, tags, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_financial_transactions(self, cursor):
        """Populate financial transaction tables"""
        print("  📊 Populating financial transactions...")
        
        # Get IDs needed
        cursor.execute("SELECT cost_center_id FROM cost_centers LIMIT 500")
        cc_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT profit_center_id FROM profit_centers LIMIT 100")
        pc_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT account_id FROM gl_accounts")
        gl_ids = [row[0] for row in cursor.fetchall()]
        
        # General Ledger Entries
        gl_entries = []
        current_year = datetime.datetime.now().year
        
        for i in range(100000):  # 100k GL entries
            posting_date = fake.date_between(start_date='-1y', end_date='now')
            fiscal_year = posting_date.year
            fiscal_period = posting_date.month
            
            amount = round(random.uniform(100, 100000), 2)
            is_debit = random.random() > 0.5
            
            gl_entries.append((
                f'JE{fiscal_year}{i+1:08d}',
                posting_date,
                fiscal_year,
                fiscal_period,
                random.choice(gl_ids),
                random.choice(cc_ids) if cc_ids else None,
                random.choice(pc_ids) if pc_ids else None,
                amount if is_debit else 0,
                amount if not is_debit else 0,
                'USD',
                f'REF{random.randint(100000, 999999)}',
                random.choice(['PO', 'SO', 'INV', 'JE', 'PR']),
                fake.text(max_nb_chars=100),
                fake.name()
            ))
        
        # Insert GL entries in batches
        batch_size = 10000
        for i in range(0, len(gl_entries), batch_size):
            batch = gl_entries[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO general_ledger_entries (
                    journal_number, posting_date, fiscal_year, fiscal_period,
                    gl_account_id, cost_center_id, profit_center_id,
                    debit_amount, credit_amount, currency, reference_document,
                    document_type, text_description, created_by
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
        # Material Movements
        print("  📊 Populating material movements...")
        
        cursor.execute("SELECT material_id FROM materials LIMIT 5000")
        material_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT location_id FROM inventory_locations LIMIT 1000")
        location_ids = [row[0] for row in cursor.fetchall()]
        
        movements_data = []
        movement_types = ['Goods Receipt', 'Goods Issue', 'Transfer', 'Adjustment', 'Return']
        
        for i in range(50000):  # 50k movements
            movements_data.append((
                f'MVMT{datetime.datetime.now().year}{i+1:08d}',
                random.choice(movement_types),
                random.choice(material_ids),
                round(random.uniform(1, 1000), 4),
                random.choice(['EA', 'KG', 'L', 'BOX']),
                random.choice(location_ids),
                random.choice(location_ids),
                fake.date_time_between(start_date='-6m', end_date='now'),
                f'{random.choice(["PO", "SO", "WO"])}{random.randint(100000, 999999)}',
                random.choice(['01', '02', '03', '04', '05']),
                fake.name()
            ))
        
        # Insert movements in batches
        for i in range(0, len(movements_data), batch_size):
            batch = movements_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO material_movements (
                    movement_number, movement_type, material_id, quantity,
                    unit_of_measure, from_location_id, to_location_id,
                    movement_date, reference_document, reason_code, created_by
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_assets(self, cursor):
        """Populate asset master and depreciation"""
        print("  📊 Populating assets...")
        
        # Get location and vendor IDs
        cursor.execute("SELECT location_id FROM inventory_locations LIMIT 500")
        location_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT vendor_id FROM vendors LIMIT 500")
        vendor_ids = [row[0] for row in cursor.fetchall()]
        
        assets_data = []
        asset_classes = ['Machinery', 'Building', 'Vehicle', 'IT Equipment', 'Furniture']
        
        for i in range(10000):  # 10k assets
            acquisition_date = fake.date_between(start_date='-15y', end_date='-1y')
            acquisition_value = round(random.uniform(5000, 5000000), 2)
            useful_life = random.choice([3, 5, 7, 10, 15, 20, 30])
            residual_value = round(acquisition_value * 0.1, 2)
            
            # Calculate current book value (simplified)
            years_passed = (datetime.date.today() - acquisition_date).days / 365
            depreciation = (acquisition_value - residual_value) * min(years_passed / useful_life, 1)
            current_book_value = max(acquisition_value - depreciation, residual_value)
            
            assets_data.append((
                f'ASSET{i+1:08d}',
                fake.catch_phrase() + ' Asset',
                random.choice(asset_classes),
                random.choice(['Production', 'Support', 'Infrastructure']),
                acquisition_date,
                acquisition_value,
                random.choice(['Straight Line', 'Declining Balance']),
                useful_life,
                residual_value,
                round(current_book_value, 2),
                random.choice(location_ids) if location_ids else None,
                fake.name(),
                random.choice(vendor_ids) if vendor_ids else None,
                acquisition_date + datetime.timedelta(days=365*random.randint(1, 3)),
                None,  # disposal_date
                True
            ))
        
        cursor.executemany("""
            INSERT INTO asset_master (
                asset_number, asset_description, asset_class, asset_type,
                acquisition_date, acquisition_value, depreciation_method,
                useful_life_years, residual_value, current_book_value,
                location_id, responsible_person, vendor_id, warranty_expiry,
                disposal_date, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, assets_data)
        
        # Create depreciation schedules for some assets
        print("  📊 Populating depreciation schedules...")
        
        cursor.execute("SELECT asset_id, acquisition_value, residual_value, useful_life_years FROM asset_master LIMIT 1000")
        asset_info = cursor.fetchall()
        
        depreciation_data = []
        current_year = datetime.datetime.now().year
        
        for asset_id, acq_value, residual_value, useful_life in asset_info:
            annual_depreciation = (acq_value - residual_value) / useful_life
            accumulated = 0
            
            for year in range(current_year - 5, current_year + 1):
                for period in range(1, 13):
                    monthly_dep = annual_depreciation / 12
                    accumulated += monthly_dep
                    book_value = acq_value - accumulated
                    
                    if book_value >= residual_value:
                        depreciation_data.append((
                            asset_id,
                            year,
                            period,
                            round(monthly_dep, 2),
                            round(accumulated, 2),
                            round(book_value, 2),
                            year < current_year,  # posted
                            datetime.date(year, period, 28) if year < current_year else None
                        ))
        
        # Insert depreciation in batches
        batch_size = 10000
        for i in range(0, len(depreciation_data), batch_size):
            batch = depreciation_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO depreciation_schedule (
                    asset_id, fiscal_year, fiscal_period, depreciation_amount,
                    accumulated_depreciation, book_value, posted, posting_date
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_tax_and_currency(self, cursor):
        """Populate tax codes and exchange rates"""
        print("  📊 Populating tax codes and exchange rates...")
        
        # Get GL account IDs for tax accounts
        cursor.execute("SELECT account_id FROM gl_accounts WHERE account_name LIKE '%Tax%' LIMIT 10")
        tax_gl_ids = [row[0] for row in cursor.fetchall()]
        if not tax_gl_ids:
            cursor.execute("SELECT account_id FROM gl_accounts LIMIT 10")
            tax_gl_ids = [row[0] for row in cursor.fetchall()]
        
        # Tax codes
        tax_codes = [
            ('TX01', 'Sales Tax Standard', 'Output', 8.00, 'State'),
            ('TX02', 'Sales Tax Reduced', 'Output', 4.00, 'State'),
            ('TX03', 'Sales Tax Exempt', 'Output', 0.00, 'State'),
            ('TX04', 'Purchase Tax Standard', 'Input', 8.00, 'State'),
            ('TX05', 'Purchase Tax Reduced', 'Input', 4.00, 'State'),
            ('TX06', 'VAT Standard', 'VAT', 20.00, 'Federal'),
            ('TX07', 'VAT Reduced', 'VAT', 10.00, 'Federal'),
            ('TX08', 'Import Duty', 'Import', 12.00, 'Federal'),
            ('TX09', 'Export Duty', 'Export', 0.00, 'Federal'),
            ('TX10', 'Withholding Tax', 'Withholding', 15.00, 'Federal')
        ]
        
        for code, desc, tax_type, rate, jurisdiction in tax_codes:
            cursor.execute("""
                INSERT INTO tax_codes (
                    tax_code, tax_description, tax_type, tax_rate,
                    tax_jurisdiction, gl_account_id, effective_date,
                    expiry_date, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                code, desc, tax_type, rate, jurisdiction,
                random.choice(tax_gl_ids) if tax_gl_ids else None,
                datetime.date(2020, 1, 1),
                None,
                True
            ))
        
        # Exchange rates
        print("  📊 Populating exchange rates...")
        
        currencies = [
            ('USD', 'EUR', 0.85), ('USD', 'GBP', 0.73), ('USD', 'JPY', 110.0),
            ('USD', 'CNY', 6.45), ('USD', 'CAD', 1.25), ('USD', 'AUD', 1.35),
            ('EUR', 'USD', 1.18), ('EUR', 'GBP', 0.86), ('EUR', 'JPY', 129.0),
            ('GBP', 'USD', 1.37), ('GBP', 'EUR', 1.16), ('JPY', 'USD', 0.0091)
        ]
        
        exchange_data = []
        
        # Create historical exchange rates
        for days_back in range(365):
            rate_date = datetime.date.today() - datetime.timedelta(days=days_back)
            
            for from_curr, to_curr, base_rate in currencies:
                # Add some variation to rates
                variation = random.uniform(-0.03, 0.03)
                rate = base_rate * (1 + variation)
                
                exchange_data.append((
                    from_curr,
                    to_curr,
                    round(rate, 6),
                    'Daily',
                    rate_date,
                    'Central Bank'
                ))
        
        # Insert exchange rates in batches
        batch_size = 5000
        for i in range(0, len(exchange_data), batch_size):
            batch = exchange_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO exchange_rates (
                    from_currency, to_currency, exchange_rate,
                    rate_type, effective_date, source
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (from_currency, to_currency, rate_type, effective_date)
                DO NOTHING
            """, batch)
            
        # Budget planning
        print("  📊 Populating budget planning...")
        
        cursor.execute("SELECT department_id FROM departments LIMIT 100")
        dept_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT cost_center_id FROM cost_centers LIMIT 200")
        cc_ids = [row[0] for row in cursor.fetchall()]
        
        budget_headers = []
        budget_lines = []
        current_year = datetime.datetime.now().year
        
        for i in range(1000):  # 1000 budgets
            budget_code = f'BUD{current_year}{i+1:05d}'
            
            budget_headers.append((
                budget_code,
                f'Budget {fake.catch_phrase()}',
                random.choice(['Operating', 'Capital', 'Project']),
                current_year,
                random.choice(dept_ids) if dept_ids else None,
                random.choice(cc_ids) if cc_ids else None,
                round(random.uniform(100000, 10000000), 2),
                'USD',
                'Approved',
                fake.name(),
                True
            ))
            
            # Create budget lines (monthly breakdown)
            cursor.execute("SELECT account_id FROM gl_accounts WHERE account_type = 'Expense' LIMIT 20")
            expense_accounts = [row[0] for row in cursor.fetchall()]
            
            for month in range(1, 13):
                for gl_id in random.sample(expense_accounts, min(5, len(expense_accounts))):
                    budget_amount = round(random.uniform(5000, 100000), 2)
                    actual_amount = round(budget_amount * random.uniform(0.8, 1.2), 2) if month <= datetime.datetime.now().month else 0
                    
                    budget_lines.append((
                        i + 1,  # budget_id
                        gl_id,
                        month,
                        budget_amount,
                        actual_amount,
                        actual_amount - budget_amount,
                        round(((actual_amount - budget_amount) / budget_amount * 100) if budget_amount > 0 else 0, 2)
                    ))
        
        # Insert budget headers
        cursor.executemany("""
            INSERT INTO budget_planning (
                budget_code, budget_name, budget_type, fiscal_year,
                department_id, cost_center_id, budget_amount, currency,
                approval_status, approved_by, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, budget_headers)
        
        # Insert budget lines
        batch_size = 10000
        for i in range(0, len(budget_lines), batch_size):
            batch = budget_lines[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO budget_lines (
                    budget_id, gl_account_id, period, budget_amount,
                    actual_amount, variance_amount, variance_percentage
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
        # Notification templates
        print("  📊 Populating notification templates...")
        
        templates = [
            ('NTF001', 'Purchase Order Approval', 'Approval', 'Purchase Order {{po_number}} Pending Approval', 
             'Purchase Order {{po_number}} for {{vendor_name}} with amount {{amount}} requires your approval.', 
             'Approver,Manager', 'PO_CREATED'),
            ('NTF002', 'Low Stock Alert', 'Alert', 'Low Stock Alert for {{material_name}}',
             'Material {{material_name}} has reached reorder point. Current stock: {{current_stock}}, Reorder point: {{reorder_point}}.',
             'Purchaser,Warehouse Manager', 'LOW_STOCK'),
            ('NTF003', 'Equipment Maintenance Due', 'Reminder', 'Maintenance Due for {{equipment_name}}',
             'Equipment {{equipment_name}} is due for maintenance on {{due_date}}. Please schedule maintenance.',
             'Maintenance Manager,Technician', 'MAINTENANCE_DUE'),
            ('NTF004', 'Quality Alert', 'Alert', 'Quality Issue Detected - {{inspection_type}}',
             'Quality inspection failed for {{product_name}}. Defect rate: {{defect_rate}}%. Immediate action required.',
             'Quality Manager,Production Manager', 'QUALITY_FAIL'),
            ('NTF005', 'Contract Expiry', 'Reminder', 'Contract {{contract_number}} Expiring Soon',
             'Contract {{contract_number}} with {{vendor_name}} will expire on {{expiry_date}}. Please review for renewal.',
             'Procurement Manager,Contract Administrator', 'CONTRACT_EXPIRY')
        ]
        
        cursor.executemany("""
            INSERT INTO notification_templates (
                template_code, template_name, notification_type,
                subject_template, body_template, recipient_roles,
                trigger_events, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, TRUE)
        """, templates)
        
        print("✅ All PostgreSQL data population completed successfully!")
        
    def close(self):
        """Close database connection"""
        if self.conn:
            self.conn.close()
            print("🔒 PostgreSQL connection closed")

class MySQLCompleteOntology:
    """MySQL: ALL Operational & Transactional Ontologies (50 ontologies)"""
    
    def __init__(self):
        self.conn = None
        
    def connect(self):
        """Connect to MySQL"""
        try:
            # First try to connect without database
            mysql_config_no_db = MYSQL_CONFIG.copy()
            mysql_config_no_db.pop('database', None)
            
            temp_conn = mysql.connector.connect(**mysql_config_no_db)
            cursor = temp_conn.cursor()
            
            # Create database if it doesn't exist
            cursor.execute(f"DROP DATABASE IF EXISTS {MYSQL_CONFIG['database']}")
            cursor.execute(f"CREATE DATABASE {MYSQL_CONFIG['database']}")
            cursor.close()
            temp_conn.close()
            
            # Connect to the new database
            self.conn = mysql.connector.connect(**MYSQL_CONFIG)
            print(f"✅ Connected to MySQL database: {MYSQL_CONFIG['database']}")
        except Exception as e:
            print(f"❌ MySQL connection error: {e}")
            raise
            
    def create_all_tables(self):
        """Create all 50 MySQL operational tables in correct order"""
        cursor = self.conn.cursor()
        
        print("\n🏗️  Creating MySQL operational tables...")
        
        # EQUIPMENT ONTOLOGIES (13 ontologies)
        
        # 1. Production Machines
        cursor.execute("""
            CREATE TABLE production_machines (
                machine_id INT AUTO_INCREMENT PRIMARY KEY,
                machine_number VARCHAR(50) UNIQUE NOT NULL,
                machine_name VARCHAR(200),
                machine_type VARCHAR(50),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                serial_number VARCHAR(100),
                installation_date DATE,
                commissioning_date DATE,
                capacity_rating DECIMAL(12,4),
                power_rating_kw DECIMAL(8,2),
                voltage_rating VARCHAR(20),
                current_rating DECIMAL(8,2),
                operating_temperature_range VARCHAR(50),
                maintenance_schedule VARCHAR(100),
                warranty_expiry_date DATE,
                depreciation_method VARCHAR(50),
                asset_value DECIMAL(15,2),
                location VARCHAR(100),
                plant_id INT,
                production_line_id INT,
                status VARCHAR(20) DEFAULT 'Operational',
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_plant (plant_id),
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 2. Sensors
        cursor.execute("""
            CREATE TABLE sensors (
                sensor_id INT AUTO_INCREMENT PRIMARY KEY,
                sensor_tag VARCHAR(50) UNIQUE NOT NULL,
                sensor_description TEXT,
                sensor_type VARCHAR(50),
                measurement_range VARCHAR(100),
                accuracy DECIMAL(8,6),
                resolution DECIMAL(10,8),
                response_time DECIMAL(8,3),
                calibration_date DATE,
                calibration_due_date DATE,
                calibration_certificate VARCHAR(100),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                serial_number VARCHAR(100),
                installation_date DATE,
                location VARCHAR(100),
                equipment_id INT,
                process_connection VARCHAR(50),
                electrical_connection VARCHAR(50),
                power_supply VARCHAR(20),
                output_signal VARCHAR(50),
                communication_protocol VARCHAR(50),
                network_address VARCHAR(50),
                environmental_rating VARCHAR(20),
                temperature_rating VARCHAR(50),
                pressure_rating VARCHAR(50),
                material_compatibility TEXT,
                hazardous_area_classification VARCHAR(50),
                maintenance_interval INT,
                last_maintenance_date DATE,
                next_maintenance_date DATE,
                status VARCHAR(20) DEFAULT 'Active',
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_equipment (equipment_id)
            )
        """)
        
        # 3. Tools
        cursor.execute("""
            CREATE TABLE tools (
                tool_id INT AUTO_INCREMENT PRIMARY KEY,
                tool_number VARCHAR(50) UNIQUE NOT NULL,
                tool_name VARCHAR(200),
                tool_type VARCHAR(50),
                tool_category VARCHAR(50),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                serial_number VARCHAR(100),
                purchase_date DATE,
                warranty_expiry DATE,
                tool_condition VARCHAR(30),
                location VARCHAR(100),
                assigned_to VARCHAR(100),
                maintenance_schedule VARCHAR(100),
                last_maintenance_date DATE,
                tool_cost DECIMAL(10,2),
                calibration_required BOOLEAN DEFAULT FALSE,
                safety_requirements TEXT,
                usage_instructions TEXT,
                storage_requirements TEXT,
                production_line_id INT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 4. Conveyor Systems
        cursor.execute("""
            CREATE TABLE conveyor_systems (
                conveyor_id INT AUTO_INCREMENT PRIMARY KEY,
                conveyor_number VARCHAR(50) UNIQUE NOT NULL,
                conveyor_name VARCHAR(200),
                conveyor_type VARCHAR(50),
                length DECIMAL(8,2),
                width DECIMAL(6,2),
                speed DECIMAL(6,2),
                capacity DECIMAL(10,2),
                motor_power DECIMAL(8,2),
                drive_type VARCHAR(50),
                belt_material VARCHAR(100),
                support_structure VARCHAR(100),
                control_system VARCHAR(100),
                safety_features TEXT,
                maintenance_requirements TEXT,
                installation_date DATE,
                location VARCHAR(100),
                production_line_id INT,
                operational_status VARCHAR(30),
                energy_consumption DECIMAL(8,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 5. Storage Tanks
        cursor.execute("""
            CREATE TABLE storage_tanks (
                tank_id INT AUTO_INCREMENT PRIMARY KEY,
                tank_number VARCHAR(50) UNIQUE NOT NULL,
                tank_name VARCHAR(200),
                tank_type VARCHAR(50),
                capacity DECIMAL(12,4),
                material VARCHAR(100),
                dimensions VARCHAR(100),
                pressure_rating DECIMAL(8,2),
                temperature_rating VARCHAR(50),
                contents VARCHAR(200),
                fill_level DECIMAL(5,2),
                safety_systems TEXT,
                inspection_schedule VARCHAR(100),
                last_inspection_date DATE,
                certification_status VARCHAR(50),
                location VARCHAR(100),
                production_line_id INT,
                environmental_controls TEXT,
                leak_detection_system BOOLEAN DEFAULT TRUE,
                emergency_procedures TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 6. Pumps
        cursor.execute("""
            CREATE TABLE pumps (
                pump_id INT AUTO_INCREMENT PRIMARY KEY,
                pump_number VARCHAR(50) UNIQUE NOT NULL,
                pump_name VARCHAR(200),
                pump_type VARCHAR(50),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                capacity DECIMAL(10,4),
                head DECIMAL(8,2),
                power_rating DECIMAL(8,2),
                efficiency DECIMAL(5,2),
                suction_size VARCHAR(20),
                discharge_size VARCHAR(20),
                impeller_material VARCHAR(100),
                casing_material VARCHAR(100),
                seal_type VARCHAR(50),
                drive_type VARCHAR(50),
                installation_date DATE,
                location VARCHAR(100),
                production_line_id INT,
                operational_status VARCHAR(30),
                maintenance_schedule VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 7. Valves
        cursor.execute("""
            CREATE TABLE valves (
                valve_id INT AUTO_INCREMENT PRIMARY KEY,
                valve_number VARCHAR(50) UNIQUE NOT NULL,
                valve_name VARCHAR(200),
                valve_type VARCHAR(50),
                size VARCHAR(20),
                pressure_class VARCHAR(20),
                material VARCHAR(100),
                end_connections VARCHAR(50),
                actuator_type VARCHAR(50),
                control_type VARCHAR(50),
                flow_coefficient DECIMAL(8,4),
                temperature_rating VARCHAR(50),
                service_medium VARCHAR(100),
                position_feedback BOOLEAN DEFAULT FALSE,
                fail_safe_position VARCHAR(20),
                installation_date DATE,
                location VARCHAR(100),
                production_line_id INT,
                calibration_date DATE,
                maintenance_schedule VARCHAR(100),
                operational_status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 8. Motors
        cursor.execute("""
            CREATE TABLE motors (
                motor_id INT AUTO_INCREMENT PRIMARY KEY,
                motor_number VARCHAR(50) UNIQUE NOT NULL,
                motor_name VARCHAR(200),
                motor_type VARCHAR(50),
                power_rating DECIMAL(8,2),
                voltage_rating VARCHAR(20),
                current_rating DECIMAL(8,2),
                speed_rating INT,
                efficiency_class VARCHAR(10),
                protection_class VARCHAR(10),
                cooling_method VARCHAR(50),
                mounting_type VARCHAR(50),
                connection_type VARCHAR(50),
                insulation_class VARCHAR(10),
                duty_cycle VARCHAR(20),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                serial_number VARCHAR(100),
                installation_date DATE,
                location VARCHAR(100),
                production_line_id INT,
                operational_status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 9. Robots
        cursor.execute("""
            CREATE TABLE robots (
                robot_id INT AUTO_INCREMENT PRIMARY KEY,
                robot_number VARCHAR(50) UNIQUE NOT NULL,
                robot_name VARCHAR(200),
                robot_type VARCHAR(50),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                payload_capacity DECIMAL(8,2),
                reach DECIMAL(8,2),
                degrees_of_freedom INT,
                repeatability DECIMAL(8,6),
                controller_model VARCHAR(100),
                programming_language VARCHAR(50),
                safety_features TEXT,
                end_of_arm_tooling TEXT,
                vision_system BOOLEAN DEFAULT FALSE,
                installation_date DATE,
                location VARCHAR(100),
                production_line_id INT,
                operational_hours INT,
                maintenance_schedule VARCHAR(100),
                software_version VARCHAR(50),
                operational_status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 10. AGVs
        cursor.execute("""
            CREATE TABLE agvs (
                agv_id INT AUTO_INCREMENT PRIMARY KEY,
                agv_number VARCHAR(50) UNIQUE NOT NULL,
                agv_name VARCHAR(200),
                agv_type VARCHAR(50),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                load_capacity DECIMAL(8,2),
                battery_type VARCHAR(50),
                battery_capacity DECIMAL(8,2),
                charging_time INT,
                operating_time INT,
                navigation_system VARCHAR(50),
                communication_protocol VARCHAR(50),
                safety_sensors TEXT,
                dimensions VARCHAR(100),
                weight DECIMAL(8,2),
                installation_date DATE,
                operational_status VARCHAR(30),
                current_location VARCHAR(100),
                production_line_id INT,
                software_version VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 11. HMI Panels
        cursor.execute("""
            CREATE TABLE hmi_panels (
                hmi_id INT AUTO_INCREMENT PRIMARY KEY,
                hmi_number VARCHAR(50) UNIQUE NOT NULL,
                hmi_name VARCHAR(200),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                screen_size VARCHAR(20),
                screen_resolution VARCHAR(20),
                touch_screen BOOLEAN DEFAULT TRUE,
                operating_system VARCHAR(50),
                communication_ports TEXT,
                power_supply VARCHAR(50),
                protection_rating VARCHAR(10),
                operating_temperature VARCHAR(50),
                software_version VARCHAR(50),
                installation_date DATE,
                location VARCHAR(100),
                connected_plc VARCHAR(50),
                production_line_id INT,
                operational_status VARCHAR(30),
                maintenance_schedule VARCHAR(100),
                user_access_control BOOLEAN DEFAULT TRUE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 12. PLCs
        cursor.execute("""
            CREATE TABLE plcs (
                plc_id INT AUTO_INCREMENT PRIMARY KEY,
                plc_number VARCHAR(50) UNIQUE NOT NULL,
                plc_name VARCHAR(200),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                cpu_type VARCHAR(50),
                memory_size VARCHAR(20),
                input_output_count INT,
                communication_protocols TEXT,
                power_supply VARCHAR(50),
                programming_software VARCHAR(100),
                program_version VARCHAR(50),
                backup_battery BOOLEAN DEFAULT TRUE,
                expansion_modules TEXT,
                installation_date DATE,
                location VARCHAR(100),
                network_address VARCHAR(50),
                production_line_id INT,
                operational_status VARCHAR(30),
                last_program_update DATE,
                redundancy_configuration VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # 13. Variable Frequency Drives
        cursor.execute("""
            CREATE TABLE variable_frequency_drives (
                vfd_id INT AUTO_INCREMENT PRIMARY KEY,
                vfd_number VARCHAR(50) UNIQUE NOT NULL,
                vfd_name VARCHAR(200),
                manufacturer VARCHAR(100),
                model_number VARCHAR(100),
                power_rating DECIMAL(8,2),
                voltage_rating VARCHAR(20),
                current_rating DECIMAL(8,2),
                frequency_range VARCHAR(20),
                control_method VARCHAR(50),
                protection_features TEXT,
                communication_interface VARCHAR(50),
                display_type VARCHAR(50),
                enclosure_type VARCHAR(20),
                cooling_method VARCHAR(50),
                installation_date DATE,
                location VARCHAR(100),
                connected_motor VARCHAR(50),
                production_line_id INT,
                parameter_settings TEXT,
                operational_status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id)
            )
        """)
        
        # PRODUCTION LINES (referenced by equipment)
        cursor.execute("""
            CREATE TABLE production_lines (
                line_id INT AUTO_INCREMENT PRIMARY KEY,
                line_code VARCHAR(50) UNIQUE NOT NULL,
                line_name VARCHAR(200),
                line_type VARCHAR(50),
                plant_id INT,
                capacity_per_hour DECIMAL(12,4),
                efficiency_target DECIMAL(5,2),
                oee_target DECIMAL(5,2),
                current_status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_plant (plant_id)
            )
        """)
        
        # TRANSACTIONAL ONTOLOGIES
        
        # 14. Work Order Header
        cursor.execute("""
            CREATE TABLE work_order_header (
                work_order_id INT AUTO_INCREMENT PRIMARY KEY,
                work_order_number VARCHAR(50) UNIQUE NOT NULL,
                work_order_type VARCHAR(50),
                product_id INT,
                production_line_id INT,
                plant_id INT,
                planned_quantity DECIMAL(15,4),
                actual_quantity DECIMAL(15,4) DEFAULT 0,
                quantity_unit VARCHAR(20),
                planned_start_date DATETIME,
                actual_start_date DATETIME,
                planned_end_date DATETIME,
                actual_end_date DATETIME,
                work_order_status VARCHAR(30) DEFAULT 'Created',
                priority VARCHAR(20) DEFAULT 'Normal',
                responsible_person_id INT,
                cost_center VARCHAR(20),
                routing_number VARCHAR(50),
                bill_of_materials VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                is_active BOOLEAN DEFAULT TRUE,
                INDEX idx_line (production_line_id),
                INDEX idx_plant (plant_id),
                INDEX idx_status (work_order_status)
            )
        """)
        
        # 15. Work Order Operations
        cursor.execute("""
            CREATE TABLE work_order_operations (
                operation_id INT AUTO_INCREMENT PRIMARY KEY,
                work_order_id INT,
                operation_number VARCHAR(20),
                operation_description TEXT,
                work_center VARCHAR(50),
                machine_id INT,
                planned_start DATETIME,
                actual_start DATETIME,
                planned_end DATETIME,
                actual_end DATETIME,
                setup_time DECIMAL(8,2),
                run_time DECIMAL(8,2),
                labor_hours DECIMAL(8,2),
                operation_status VARCHAR(30) DEFAULT 'Pending',
                quality_check_required BOOLEAN DEFAULT TRUE,
                operator_id INT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_wo (work_order_id),
                INDEX idx_machine (machine_id),
                FOREIGN KEY (work_order_id) REFERENCES work_order_header(work_order_id)
            )
        """)
        
        # 16. Quality Inspection Header
        cursor.execute("""
            CREATE TABLE quality_inspection_header (
                inspection_id INT AUTO_INCREMENT PRIMARY KEY,
                inspection_number VARCHAR(50) UNIQUE NOT NULL,
                inspection_type VARCHAR(50),
                work_order_number VARCHAR(50),
                material_id INT,
                batch_number VARCHAR(50),
                inspection_date DATETIME,
                inspector_id INT,
                inspection_status VARCHAR(30),
                sampling_plan VARCHAR(50),
                sample_size INT,
                acceptance_criteria TEXT,
                overall_result VARCHAR(20),
                comments TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_wo (work_order_number),
                INDEX idx_batch (batch_number)
            )
        """)
        
        # 17. Quality Inspection Results
        cursor.execute("""
            CREATE TABLE quality_inspection_results (
                result_id INT AUTO_INCREMENT PRIMARY KEY,
                inspection_id INT,
                test_parameter VARCHAR(100),
                test_method VARCHAR(100),
                specification_min DECIMAL(15,6),
                specification_max DECIMAL(15,6),
                actual_value DECIMAL(15,6),
                unit_of_measure VARCHAR(20),
                test_result VARCHAR(20),
                deviation DECIMAL(15,6),
                test_equipment VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_inspection (inspection_id),
                FOREIGN KEY (inspection_id) REFERENCES quality_inspection_header(inspection_id)
            )
        """)
        
        # 18. Maintenance Order Header
        cursor.execute("""
            CREATE TABLE maintenance_order_header (
                maintenance_id INT AUTO_INCREMENT PRIMARY KEY,
                maintenance_order_number VARCHAR(50) UNIQUE NOT NULL,
                maintenance_type VARCHAR(50),
                equipment_id INT,
                equipment_number VARCHAR(50),
                priority VARCHAR(20),
                scheduled_start DATETIME,
                actual_start DATETIME,
                scheduled_end DATETIME,
                actual_end DATETIME,
                maintenance_status VARCHAR(30) DEFAULT 'Scheduled',
                requested_by INT,
                assigned_to INT,
                supervisor_id INT,
                work_description TEXT,
                safety_requirements TEXT,
                estimated_hours DECIMAL(8,2),
                actual_hours DECIMAL(8,2),
                estimated_cost DECIMAL(12,2),
                actual_cost DECIMAL(12,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_equipment (equipment_id),
                INDEX idx_status (maintenance_status)
            )
        """)
        
        # 19. Maintenance Tasks
        cursor.execute("""
            CREATE TABLE maintenance_tasks (
                task_id INT AUTO_INCREMENT PRIMARY KEY,
                maintenance_id INT,
                task_sequence INT,
                task_description TEXT,
                task_type VARCHAR(50),
                estimated_duration DECIMAL(6,2),
                actual_duration DECIMAL(6,2),
                technician_id INT,
                parts_required TEXT,
                tools_required TEXT,
                task_status VARCHAR(30) DEFAULT 'Pending',
                completion_date DATETIME,
                verification_required BOOLEAN DEFAULT FALSE,
                verified_by INT,
                comments TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_maintenance (maintenance_id),
                FOREIGN KEY (maintenance_id) REFERENCES maintenance_order_header(maintenance_id)
            )
        """)
        
        # 20. Production Performance
        cursor.execute("""
            CREATE TABLE production_performance (
                performance_id INT AUTO_INCREMENT PRIMARY KEY,
                production_line_id INT,
                work_order_id INT,
                shift_date DATE,
                shift VARCHAR(20),
                planned_quantity DECIMAL(15,4),
                actual_quantity DECIMAL(15,4),
                good_quantity DECIMAL(15,4),
                scrap_quantity DECIMAL(15,4),
                rework_quantity DECIMAL(15,4),
                planned_runtime DECIMAL(8,2),
                actual_runtime DECIMAL(8,2),
                downtime DECIMAL(8,2),
                availability DECIMAL(5,2),
                performance_rate DECIMAL(5,2),
                quality_rate DECIMAL(5,2),
                oee DECIMAL(5,2),
                downtime_reasons TEXT,
                operator_count INT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_line (production_line_id),
                INDEX idx_wo (work_order_id),
                INDEX idx_shift_date (shift_date)
            )
        """)
        
        # 21. Batch Record Header
        cursor.execute("""
            CREATE TABLE batch_record_header (
                batch_id INT AUTO_INCREMENT PRIMARY KEY,
                batch_number VARCHAR(50) UNIQUE NOT NULL,
                product_id INT,
                recipe_id INT,
                batch_size DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                production_line_id INT,
                planned_start DATETIME,
                actual_start DATETIME,
                planned_end DATETIME,
                actual_end DATETIME,
                batch_status VARCHAR(30) DEFAULT 'Planned',
                quality_status VARCHAR(30),
                expiry_date DATE,
                operator_id INT,
                supervisor_id INT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_product (product_id),
                INDEX idx_line (production_line_id),
                INDEX idx_status (batch_status)
            )
        """)
        
        # 22. Batch Record Details
        cursor.execute("""
            CREATE TABLE batch_record_details (
                detail_id INT AUTO_INCREMENT PRIMARY KEY,
                batch_id INT,
                step_number INT,
                step_description TEXT,
                material_id INT,
                planned_quantity DECIMAL(15,4),
                actual_quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                lot_number VARCHAR(50),
                addition_time DATETIME,
                temperature DECIMAL(8,2),
                pressure DECIMAL(8,2),
                mixing_time DECIMAL(8,2),
                operator_id INT,
                verified_by INT,
                comments TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_batch (batch_id),
                FOREIGN KEY (batch_id) REFERENCES batch_record_header(batch_id)
            )
        """)
        
        # 23. Equipment Utilization
        cursor.execute("""
            CREATE TABLE equipment_utilization (
                utilization_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT,
                equipment_type VARCHAR(50),
                utilization_date DATE,
                shift VARCHAR(20),
                planned_hours DECIMAL(6,2),
                available_hours DECIMAL(6,2),
                running_hours DECIMAL(6,2),
                idle_hours DECIMAL(6,2),
                maintenance_hours DECIMAL(6,2),
                breakdown_hours DECIMAL(6,2),
                changeover_hours DECIMAL(6,2),
                utilization_percentage DECIMAL(5,2),
                efficiency_percentage DECIMAL(5,2),
                production_count INT,
                reject_count INT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_equipment (equipment_id),
                INDEX idx_date (utilization_date)
            )
        """)
        
        # 24. Shift Schedule
        cursor.execute("""
            CREATE TABLE shift_schedule (
                schedule_id INT AUTO_INCREMENT PRIMARY KEY,
                plant_id INT,
                production_line_id INT,
                shift_date DATE,
                shift_name VARCHAR(20),
                shift_start_time TIME,
                shift_end_time TIME,
                break_minutes INT,
                planned_production_hours DECIMAL(6,2),
                supervisor_id INT,
                operator_count INT,
                helper_count INT,
                work_orders TEXT,
                special_instructions TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_plant (plant_id),
                INDEX idx_line (production_line_id),
                INDEX idx_date (shift_date)
            )
        """)
        
        # 25. Downtime Tracking
        cursor.execute("""
            CREATE TABLE downtime_tracking (
                downtime_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT,
                production_line_id INT,
                downtime_start DATETIME,
                downtime_end DATETIME,
                duration_minutes DECIMAL(8,2),
                downtime_category VARCHAR(50),
                downtime_reason VARCHAR(100),
                detailed_description TEXT,
                impact_level VARCHAR(20),
                production_loss DECIMAL(12,4),
                operator_id INT,
                technician_id INT,
                resolution_action TEXT,
                preventive_action TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_equipment (equipment_id),
                INDEX idx_line (production_line_id),
                INDEX idx_start_time (downtime_start)
            )
        """)
        
        # 26. Process Parameters
        cursor.execute("""
            CREATE TABLE process_parameters (
                parameter_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT,
                parameter_name VARCHAR(100),
                parameter_type VARCHAR(50),
                setpoint_value DECIMAL(15,6),
                min_value DECIMAL(15,6),
                max_value DECIMAL(15,6),
                unit_of_measure VARCHAR(20),
                control_type VARCHAR(50),
                alarm_enabled BOOLEAN DEFAULT TRUE,
                alarm_low DECIMAL(15,6),
                alarm_high DECIMAL(15,6),
                interlock_enabled BOOLEAN DEFAULT FALSE,
                interlock_value DECIMAL(15,6),
                last_calibration DATE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_equipment (equipment_id)
            )
        """)
        
        # 27. Recipe Management
        cursor.execute("""
            CREATE TABLE recipe_management (
                recipe_id INT AUTO_INCREMENT PRIMARY KEY,
                recipe_code VARCHAR(50) UNIQUE NOT NULL,
                recipe_name VARCHAR(200),
                product_id INT,
                version VARCHAR(20),
                status VARCHAR(30) DEFAULT 'Active',
                effective_date DATE,
                expiry_date DATE,
                created_by INT,
                approved_by INT,
                approval_date DATE,
                recipe_type VARCHAR(50),
                batch_size_min DECIMAL(15,4),
                batch_size_max DECIMAL(15,4),
                yield_percentage DECIMAL(5,2),
                process_time_hours DECIMAL(8,2),
                equipment_required TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_product (product_id),
                INDEX idx_status (status)
            )
        """)
        
        # 28. Recipe Steps
        cursor.execute("""
            CREATE TABLE recipe_steps (
                step_id INT AUTO_INCREMENT PRIMARY KEY,
                recipe_id INT,
                step_number INT,
                step_name VARCHAR(200),
                step_type VARCHAR(50),
                equipment_id INT,
                duration_minutes DECIMAL(8,2),
                temperature_setpoint DECIMAL(8,2),
                pressure_setpoint DECIMAL(8,2),
                speed_setpoint DECIMAL(8,2),
                material_additions TEXT,
                critical_parameters TEXT,
                quality_checks TEXT,
                safety_requirements TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_recipe (recipe_id),
                FOREIGN KEY (recipe_id) REFERENCES recipe_management(recipe_id)
            )
        """)
        
        # 29. Energy Consumption
        cursor.execute("""
            CREATE TABLE energy_consumption (
                consumption_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT,
                measurement_date DATE,
                measurement_hour INT,
                electricity_kwh DECIMAL(12,4),
                natural_gas_m3 DECIMAL(12,4),
                compressed_air_m3 DECIMAL(12,4),
                steam_kg DECIMAL(12,4),
                water_m3 DECIMAL(12,4),
                production_output DECIMAL(15,4),
                specific_energy_consumption DECIMAL(12,6),
                power_factor DECIMAL(4,3),
                peak_demand_kw DECIMAL(10,2),
                cost_electricity DECIMAL(12,2),
                cost_gas DECIMAL(12,2),
                cost_total DECIMAL(12,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_equipment (equipment_id),
                INDEX idx_date (measurement_date)
            )
        """)
        
        # 30. Material Consumption
        cursor.execute("""
            CREATE TABLE material_consumption (
                consumption_id INT AUTO_INCREMENT PRIMARY KEY,
                work_order_id INT,
                material_id INT,
                batch_number VARCHAR(50),
                planned_quantity DECIMAL(15,4),
                actual_quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                consumption_date DATETIME,
                operator_id INT,
                from_location VARCHAR(50),
                cost_per_unit DECIMAL(15,4),
                total_cost DECIMAL(15,2),
                variance_quantity DECIMAL(15,4),
                variance_percentage DECIMAL(5,2),
                reason_code VARCHAR(50),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_wo (work_order_id),
                INDEX idx_material (material_id),
                INDEX idx_batch (batch_number)
            )
        """)
        
        # 31. Quality Events
        cursor.execute("""
            CREATE TABLE quality_events (
                event_id INT AUTO_INCREMENT PRIMARY KEY,
                event_number VARCHAR(50) UNIQUE NOT NULL,
                event_type VARCHAR(50),
                severity VARCHAR(20),
                work_order_id INT,
                batch_number VARCHAR(50),
                product_id INT,
                equipment_id INT,
                event_date DATETIME,
                detected_by INT,
                description TEXT,
                root_cause TEXT,
                immediate_action TEXT,
                corrective_action TEXT,
                preventive_action TEXT,
                quantity_affected DECIMAL(15,4),
                cost_impact DECIMAL(12,2),
                event_status VARCHAR(30),
                closed_date DATETIME,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_wo (work_order_id),
                INDEX idx_severity (severity),
                INDEX idx_status (event_status)
            )
        """)
        
        # 32. Inventory Transactions
        cursor.execute("""
            CREATE TABLE inventory_transactions (
                transaction_id INT AUTO_INCREMENT PRIMARY KEY,
                transaction_number VARCHAR(50) UNIQUE NOT NULL,
                transaction_type VARCHAR(50),
                material_id INT,
                location_from VARCHAR(50),
                location_to VARCHAR(50),
                quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                batch_number VARCHAR(50),
                transaction_date DATETIME,
                reference_document VARCHAR(50),
                reference_type VARCHAR(30),
                performed_by INT,
                verified_by INT,
                cost_center VARCHAR(20),
                unit_cost DECIMAL(15,4),
                total_value DECIMAL(15,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_material (material_id),
                INDEX idx_batch (batch_number),
                INDEX idx_date (transaction_date)
            )
        """)
        
        # 33. Stock On Hand
        cursor.execute("""
            CREATE TABLE stock_on_hand (
                stock_id INT AUTO_INCREMENT PRIMARY KEY,
                material_id INT,
                location_id VARCHAR(50),
                batch_number VARCHAR(50),
                quantity_available DECIMAL(15,4),
                quantity_reserved DECIMAL(15,4),
                quantity_blocked DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                expiry_date DATE,
                quality_status VARCHAR(30),
                last_receipt_date DATE,
                last_issue_date DATE,
                value_available DECIMAL(15,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                INDEX idx_material (material_id),
                INDEX idx_location (location_id),
                INDEX idx_batch (batch_number)
            )
        """)
        
        # 34. Warehouse Operations
        cursor.execute("""
            CREATE TABLE warehouse_operations (
                operation_id INT AUTO_INCREMENT PRIMARY KEY,
                operation_number VARCHAR(50) UNIQUE NOT NULL,
                operation_type VARCHAR(50),
                warehouse_id INT,
                operation_date DATETIME,
                operator_id INT,
                from_location VARCHAR(50),
                to_location VARCHAR(50),
                material_id INT,
                quantity DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                handling_unit VARCHAR(50),
                equipment_used VARCHAR(50),
                duration_minutes DECIMAL(8,2),
                reference_document VARCHAR(50),
                status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_warehouse (warehouse_id),
                INDEX idx_date (operation_date),
                INDEX idx_operator (operator_id)
            )
        """)
        
        # 35. Shipping Documentation
        cursor.execute("""
            CREATE TABLE shipping_documentation (
                document_id INT AUTO_INCREMENT PRIMARY KEY,
                shipment_number VARCHAR(50) UNIQUE NOT NULL,
                document_type VARCHAR(50),
                sales_order_number VARCHAR(50),
                customer_id INT,
                ship_to_address TEXT,
                carrier_name VARCHAR(100),
                tracking_number VARCHAR(100),
                ship_date DATE,
                expected_delivery DATE,
                actual_delivery DATE,
                number_of_packages INT,
                total_weight DECIMAL(12,4),
                total_volume DECIMAL(12,4),
                freight_cost DECIMAL(12,2),
                insurance_value DECIMAL(15,2),
                special_instructions TEXT,
                delivery_status VARCHAR(30),
                pod_received BOOLEAN DEFAULT FALSE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_so (sales_order_number),
                INDEX idx_ship_date (ship_date)
            )
        """)
        
        # 36. Cost Tracking
        cursor.execute("""
            CREATE TABLE cost_tracking (
                cost_id INT AUTO_INCREMENT PRIMARY KEY,
                cost_object_type VARCHAR(50),
                cost_object_id VARCHAR(50),
                cost_element VARCHAR(50),
                cost_category VARCHAR(50),
                period_year INT,
                period_month INT,
                planned_cost DECIMAL(15,2),
                actual_cost DECIMAL(15,2),
                variance DECIMAL(15,2),
                variance_percentage DECIMAL(5,2),
                quantity_base DECIMAL(15,4),
                rate_per_unit DECIMAL(15,4),
                currency VARCHAR(10),
                cost_center VARCHAR(20),
                gl_account VARCHAR(20),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_object (cost_object_type, cost_object_id),
                INDEX idx_period (period_year, period_month)
            )
        """)
        
        # 37. KPI Metrics
        cursor.execute("""
            CREATE TABLE kpi_metrics (
                kpi_id INT AUTO_INCREMENT PRIMARY KEY,
                kpi_name VARCHAR(100),
                kpi_category VARCHAR(50),
                measurement_date DATE,
                measurement_period VARCHAR(20),
                entity_type VARCHAR(50),
                entity_id VARCHAR(50),
                target_value DECIMAL(15,4),
                actual_value DECIMAL(15,4),
                unit_of_measure VARCHAR(20),
                performance_percentage DECIMAL(5,2),
                trend VARCHAR(20),
                ytd_average DECIMAL(15,4),
                best_in_class DECIMAL(15,4),
                comments TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_kpi (kpi_name),
                INDEX idx_date (measurement_date),
                INDEX idx_entity (entity_type, entity_id)
            )
        """)
        
        # 38. Compliance Tracking
        cursor.execute("""
            CREATE TABLE compliance_tracking (
                compliance_id INT AUTO_INCREMENT PRIMARY KEY,
                compliance_type VARCHAR(50),
                regulation_standard VARCHAR(100),
                requirement_description TEXT,
                entity_type VARCHAR(50),
                entity_id VARCHAR(50),
                assessment_date DATE,
                assessor_id INT,
                compliance_status VARCHAR(30),
                findings TEXT,
                corrective_actions TEXT,
                due_date DATE,
                completion_date DATE,
                evidence_location VARCHAR(200),
                next_assessment_date DATE,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_type (compliance_type),
                INDEX idx_status (compliance_status),
                INDEX idx_due_date (due_date)
            )
        """)
        
        # 39. Change Management
        cursor.execute("""
            CREATE TABLE change_management (
                change_id INT AUTO_INCREMENT PRIMARY KEY,
                change_number VARCHAR(50) UNIQUE NOT NULL,
                change_type VARCHAR(50),
                change_category VARCHAR(50),
                requested_by INT,
                request_date DATE,
                priority VARCHAR(20),
                description TEXT,
                justification TEXT,
                impact_assessment TEXT,
                affected_areas TEXT,
                implementation_plan TEXT,
                risk_assessment TEXT,
                approval_status VARCHAR(30),
                approved_by INT,
                approval_date DATE,
                implementation_date DATE,
                completion_date DATE,
                verification_results TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_type (change_type),
                INDEX idx_status (approval_status),
                INDEX idx_priority (priority)
            )
        """)
        
        # 40. Document Control
        cursor.execute("""
            CREATE TABLE document_control (
                document_id INT AUTO_INCREMENT PRIMARY KEY,
                document_number VARCHAR(50) UNIQUE NOT NULL,
                document_title VARCHAR(200),
                document_type VARCHAR(50),
                version VARCHAR(20),
                status VARCHAR(30),
                owner_id INT,
                department_id INT,
                effective_date DATE,
                review_date DATE,
                retention_period INT,
                security_classification VARCHAR(30),
                distribution_list TEXT,
                change_history TEXT,
                approval_history TEXT,
                related_documents TEXT,
                file_location VARCHAR(500),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_type (document_type),
                INDEX idx_status (status),
                INDEX idx_owner (owner_id)
            )
        """)
        
        # 41-50. Additional Process Control Tables
        
        # 41. Process Control Loops
        cursor.execute("""
            CREATE TABLE process_control_loops (
                loop_id INT AUTO_INCREMENT PRIMARY KEY,
                loop_tag VARCHAR(50) UNIQUE NOT NULL,
                loop_description TEXT,
                control_type VARCHAR(50),
                process_variable VARCHAR(100),
                setpoint DECIMAL(15,6),
                control_mode VARCHAR(20),
                pid_parameters TEXT,
                input_sensor_id INT,
                output_device_id INT,
                alarm_settings TEXT,
                tuning_date DATE,
                tuned_by INT,
                performance_metrics TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_sensor (input_sensor_id)
            )
        """)
        
        # 42. Alarm Management
        cursor.execute("""
            CREATE TABLE alarm_management (
                alarm_id INT AUTO_INCREMENT PRIMARY KEY,
                alarm_tag VARCHAR(50),
                alarm_description TEXT,
                alarm_type VARCHAR(50),
                priority VARCHAR(20),
                equipment_id INT,
                process_area VARCHAR(50),
                trigger_value DECIMAL(15,6),
                trigger_condition VARCHAR(50),
                occurrence_time DATETIME,
                acknowledgment_time DATETIME,
                acknowledged_by INT,
                resolution_time DATETIME,
                resolved_by INT,
                root_cause TEXT,
                action_taken TEXT,
                duration_minutes DECIMAL(8,2),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_equipment (equipment_id),
                INDEX idx_priority (priority),
                INDEX idx_occurrence (occurrence_time)
            )
        """)
        
        # 43. SPC Control Charts
        cursor.execute("""
            CREATE TABLE spc_control_charts (
                chart_id INT AUTO_INCREMENT PRIMARY KEY,
                chart_name VARCHAR(100),
                process_parameter VARCHAR(100),
                product_id INT,
                measurement_date DATE,
                sample_number INT,
                sample_size INT,
                measurement_values TEXT,
                average_value DECIMAL(15,6),
                range_value DECIMAL(15,6),
                std_deviation DECIMAL(15,6),
                ucl DECIMAL(15,6),
                lcl DECIMAL(15,6),
                center_line DECIMAL(15,6),
                out_of_control BOOLEAN DEFAULT FALSE,
                violation_rules TEXT,
                operator_id INT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_product (product_id),
                INDEX idx_date (measurement_date)
            )
        """)
        
        # 44. Calibration Management
        cursor.execute("""
            CREATE TABLE calibration_management (
                calibration_id INT AUTO_INCREMENT PRIMARY KEY,
                equipment_id INT,
                calibration_type VARCHAR(50),
                calibration_date DATE,
                next_due_date DATE,
                performed_by INT,
                certificate_number VARCHAR(50),
                standard_used VARCHAR(100),
                as_found_condition VARCHAR(50),
                as_left_condition VARCHAR(50),
                calibration_points TEXT,
                uncertainty DECIMAL(10,6),
                pass_fail VARCHAR(10),
                corrective_action TEXT,
                cost DECIMAL(10,2),
                external_vendor VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_equipment (equipment_id),
                INDEX idx_due_date (next_due_date)
            )
        """)
        
        # 45. Supplier Performance
        cursor.execute("""
            CREATE TABLE supplier_performance (
                performance_id INT AUTO_INCREMENT PRIMARY KEY,
                supplier_id INT,
                evaluation_period VARCHAR(20),
                evaluation_date DATE,
                quality_rating DECIMAL(5,2),
                delivery_rating DECIMAL(5,2),
                service_rating DECIMAL(5,2),
                price_rating DECIMAL(5,2),
                overall_rating DECIMAL(5,2),
                total_orders INT,
                on_time_deliveries INT,
                quality_issues INT,
                corrective_actions INT,
                total_spend DECIMAL(15,2),
                comments TEXT,
                evaluated_by INT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_supplier (supplier_id),
                INDEX idx_period (evaluation_period)
            )
        """)
        
        # 46. Production Scheduling
        cursor.execute("""
            CREATE TABLE production_scheduling (
                schedule_id INT AUTO_INCREMENT PRIMARY KEY,
                schedule_date DATE,
                production_line_id INT,
                shift VARCHAR(20),
                product_id INT,
                work_order_number VARCHAR(50),
                sequence_number INT,
                planned_start_time DATETIME,
                planned_end_time DATETIME,
                planned_quantity DECIMAL(15,4),
                setup_time_minutes DECIMAL(8,2),
                run_time_minutes DECIMAL(8,2),
                changeover_from VARCHAR(100),
                changeover_to VARCHAR(100),
                priority VARCHAR(20),
                schedule_status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_date (schedule_date),
                INDEX idx_line (production_line_id),
                INDEX idx_wo (work_order_number)
            )
        """)
        
        # 47. Waste Management
        cursor.execute("""
            CREATE TABLE waste_management (
                waste_id INT AUTO_INCREMENT PRIMARY KEY,
                waste_type VARCHAR(50),
                waste_category VARCHAR(50),
                source_process VARCHAR(100),
                work_order_id INT,
                generation_date DATE,
                quantity DECIMAL(12,4),
                unit_of_measure VARCHAR(20),
                hazardous BOOLEAN DEFAULT FALSE,
                disposal_method VARCHAR(50),
                disposal_vendor VARCHAR(100),
                disposal_cost DECIMAL(10,2),
                disposal_date DATE,
                manifest_number VARCHAR(50),
                regulatory_compliance VARCHAR(100),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_type (waste_type),
                INDEX idx_date (generation_date)
            )
        """)
        
        # 48. Training Matrix
        cursor.execute("""
            CREATE TABLE training_matrix (
                matrix_id INT AUTO_INCREMENT PRIMARY KEY,
                employee_id INT,
                skill_category VARCHAR(50),
                skill_name VARCHAR(100),
                required_level VARCHAR(20),
                current_level VARCHAR(20),
                gap_identified BOOLEAN DEFAULT FALSE,
                training_plan VARCHAR(200),
                target_date DATE,
                last_assessment_date DATE,
                assessed_by INT,
                certification_required BOOLEAN DEFAULT FALSE,
                certification_status VARCHAR(30),
                certification_expiry DATE,
                comments TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_employee (employee_id),
                INDEX idx_skill (skill_name)
            )
        """)
        
        # 49. Customer Complaints
        cursor.execute("""
            CREATE TABLE customer_complaints (
                complaint_id INT AUTO_INCREMENT PRIMARY KEY,
                complaint_number VARCHAR(50) UNIQUE NOT NULL,
                customer_id INT,
                complaint_date DATE,
                product_id INT,
                batch_number VARCHAR(50),
                order_number VARCHAR(50),
                complaint_type VARCHAR(50),
                severity VARCHAR(20),
                description TEXT,
                investigation_findings TEXT,
                root_cause TEXT,
                corrective_action TEXT,
                preventive_action TEXT,
                response_date DATE,
                resolution_date DATE,
                customer_satisfaction VARCHAR(20),
                cost_of_complaint DECIMAL(12,2),
                handled_by INT,
                status VARCHAR(30),
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_customer (customer_id),
                INDEX idx_product (product_id),
                INDEX idx_severity (severity)
            )
        """)
        
        # 50. Innovation Projects
        cursor.execute("""
            CREATE TABLE innovation_projects (
                project_id INT AUTO_INCREMENT PRIMARY KEY,
                project_code VARCHAR(50) UNIQUE NOT NULL,
                project_name VARCHAR(200),
                project_type VARCHAR(50),
                innovation_category VARCHAR(50),
                project_leader INT,
                team_members TEXT,
                start_date DATE,
                target_completion DATE,
                actual_completion DATE,
                project_status VARCHAR(30),
                budget_allocated DECIMAL(15,2),
                budget_spent DECIMAL(15,2),
                expected_benefits TEXT,
                actual_benefits TEXT,
                roi_percentage DECIMAL(8,2),
                lessons_learned TEXT,
                intellectual_property TEXT,
                created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_leader (project_leader),
                INDEX idx_status (project_status)
            )
        """)
        
        self.conn.commit()
        cursor.close()
        print("✅ Created all 50 MySQL operational tables successfully")
        
    def populate_all_data(self):
        """Populate all MySQL operational tables with data"""
        cursor = self.conn.cursor()
        
        print("\n📊 Starting MySQL data population...")
        
        # PHASE 1: Reference Data
        self._populate_production_lines(cursor)
        
        # PHASE 2: Equipment Data
        self._populate_production_machines(cursor)
        self._populate_sensors(cursor)
        self._populate_tools(cursor)
        self._populate_conveyor_systems(cursor)
        self._populate_storage_tanks(cursor)
        self._populate_pumps(cursor)
        self._populate_valves(cursor)
        self._populate_motors(cursor)
        self._populate_robots(cursor)
        self._populate_agvs(cursor)
        self._populate_hmi_panels(cursor)
        self._populate_plcs(cursor)
        self._populate_vfds(cursor)
        
        # PHASE 3: Transactional Data
        self._populate_work_orders(cursor)
        self._populate_quality_inspections(cursor)
        self._populate_maintenance_orders(cursor)
        self._populate_production_performance(cursor)
        self._populate_batch_records(cursor)
        
        # PHASE 4: Process Data
        self._populate_process_parameters(cursor)
        self._populate_recipes(cursor)
        self._populate_energy_consumption(cursor)
        self._populate_material_consumption(cursor)
        self._populate_quality_events(cursor)
        
        # PHASE 5: Inventory and Logistics
        self._populate_inventory_transactions(cursor)
        self._populate_stock_on_hand(cursor)
        self._populate_warehouse_operations(cursor)
        self._populate_shipping_documentation(cursor)
        
        # PHASE 6: Performance and Compliance
        self._populate_kpi_metrics(cursor)
        self._populate_compliance_tracking(cursor)
        self._populate_cost_tracking(cursor)
        
        # PHASE 7: Additional Process Data
        self._populate_downtime_tracking(cursor)
        self._populate_equipment_utilization(cursor)
        self._populate_shift_schedules(cursor)
        self._populate_change_management(cursor)
        self._populate_process_control(cursor)
        self._populate_alarms(cursor)
        self._populate_spc_charts(cursor)
        self._populate_calibrations(cursor)
        self._populate_supplier_performance(cursor)
        self._populate_production_scheduling(cursor)
        self._populate_waste_management(cursor)
        self._populate_training_matrix(cursor)
        self._populate_customer_complaints(cursor)
        self._populate_innovation_projects(cursor)
        
        self.conn.commit()
        cursor.close()
        print("✅ Completed all MySQL data population successfully")
        
    def _populate_production_lines(self, cursor):
        """Populate production lines"""
        print("  📊 Populating production lines...")
        
        lines_data = []
        line_types = ['Assembly', 'Machining', 'Welding', 'Painting', 'Packaging', 'Testing']
        
        for i in range(SCALE_FACTORS['production_lines']):
            lines_data.append((
                f'LINE{i+1:05d}',
                f'Production Line {i+1:05d} - {random.choice(line_types)}',
                random.choice(line_types),
                random.randint(1, SCALE_FACTORS['plants']),  # plant_id
                round(random.uniform(100, 10000), 4),
                round(random.uniform(75, 95), 2),
                round(random.uniform(65, 85), 2),
                random.choice(['Running', 'Stopped', 'Maintenance', 'Changeover']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO production_lines (
                line_code, line_name, line_type, plant_id,
                capacity_per_hour, efficiency_target, oee_target,
                current_status, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, lines_data)
        
    def _populate_production_machines(self, cursor):
        """Populate production machines"""
        print("  📊 Populating production machines...")
        
        # Get production line IDs
        cursor.execute("SELECT line_id FROM production_lines LIMIT 500")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        machines_data = []
        machine_types = ['CNC', 'Lathe', 'Mill', 'Press', 'Drill', 'Grinder', 'Welder']
        manufacturers = ['Siemens', 'ABB', 'Fanuc', 'Kuka', 'Haas', 'DMG Mori']
        
        for i in range(SCALE_FACTORS['production_machines']):
            machines_data.append((
                f'MACH{i+1:06d}',
                f'{random.choice(machine_types)} Machine {i+1}',
                random.choice(machine_types),
                random.choice(manufacturers),
                f'Model-{random.randint(1000, 9999)}',
                f'SN{fake.uuid4()[:12]}',
                fake.date_between(start_date='-10y', end_date='-1y'),
                fake.date_between(start_date='-9y', end_date='-11m'),
                round(random.uniform(100, 10000), 4),
                round(random.uniform(5, 500), 2),
                random.choice(['220V', '380V', '440V']),
                round(random.uniform(10, 200), 2),
                f'{random.randint(-10, 40)} to {random.randint(60, 150)}°C',
                random.choice(['Daily', 'Weekly', 'Monthly']),
                fake.date_between(start_date='+1m', end_date='+3y'),
                random.choice(['Straight Line', 'Declining Balance']),
                round(random.uniform(50000, 2000000), 2),
                f'Plant {random.randint(1, 15)} Zone {chr(65 + random.randint(0, 9))}',
                random.randint(1, SCALE_FACTORS['plants']),
                random.choice(line_ids) if line_ids else None,
                random.choice(['Operational', 'Maintenance', 'Standby'])
            ))
        
        # Insert in batches
        batch_size = 1000
        for i in range(0, len(machines_data), batch_size):
            batch = machines_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO production_machines (
                    machine_number, machine_name, machine_type, manufacturer,
                    model_number, serial_number, installation_date, commissioning_date,
                    capacity_rating, power_rating_kw, voltage_rating, current_rating,
                    operating_temperature_range, maintenance_schedule, warranty_expiry_date,
                    depreciation_method, asset_value, location, plant_id,
                    production_line_id, status
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            
    def _populate_sensors(self, cursor):
        """Populate sensors"""
        print("  📊 Populating sensors...")
        
        # Get equipment IDs
        cursor.execute("SELECT machine_id FROM production_machines LIMIT 5000")
        equipment_ids = [row[0] for row in cursor.fetchall()]
        
        sensors_data = []
        sensor_types = ['Temperature', 'Pressure', 'Flow', 'Level', 'Vibration', 'pH', 'Humidity']
        protocols = ['4-20mA', 'HART', 'Modbus', 'Profibus', 'Ethernet/IP']
        
        for i in range(SCALE_FACTORS['sensors']):
            sensor_type = random.choice(sensor_types)
            sensors_data.append((
                f'SENS-{i+1:08d}',
                f'{sensor_type} Sensor at Equipment',
                sensor_type,
                f'0-{random.randint(100, 1000)} {self._get_sensor_unit(sensor_type)}',
                round(random.uniform(0.1, 2.0), 6),
                round(random.uniform(0.01, 0.1), 8),
                round(random.uniform(0.1, 5.0), 3),
                fake.date_between(start_date='-1y', end_date='-1m'),
                fake.date_between(start_date='+1m', end_date='+1y'),
                f'CERT{random.randint(100000, 999999)}',
                random.choice(['Emerson', 'Endress+Hauser', 'Yokogawa', 'ABB']),
                f'Model-{random.randint(100, 999)}',
                f'SN{fake.uuid4()[:12]}',
                fake.date_between(start_date='-5y', end_date='-1m'),
                f'Equipment Area {random.randint(1, 100)}',
                random.choice(equipment_ids) if equipment_ids else None,
                random.choice(['1/2" NPT', '3/4" NPT', 'Flanged']),
                random.choice(['M12', 'Terminal Block', 'Cable Gland']),
                '24VDC',
                random.choice(protocols),
                random.choice(['Modbus RTU', 'Modbus TCP', 'EtherNet/IP']),
                f'192.168.{random.randint(1, 254)}.{random.randint(1, 254)}',
                random.choice(['IP65', 'IP67', 'IP68']),
                f'-40 to {random.randint(80, 150)}°C',
                f'Up to {random.randint(10, 100)} bar',
                self._get_material_compatibility(sensor_type),
                random.choice(['None', 'Zone 1', 'Zone 2']),
                random.choice([30, 90, 180, 365]),
                fake.date_between(start_date='-30d', end_date='now'),
                fake.date_between(start_date='+30d', end_date='+365d'),
                'Active'
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(sensors_data), batch_size):
            batch = sensors_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO sensors (
                    sensor_tag, sensor_description, sensor_type, measurement_range,
                    accuracy, resolution, response_time, calibration_date,
                    calibration_due_date, calibration_certificate, manufacturer,
                    model_number, serial_number, installation_date, location,
                    equipment_id, process_connection, electrical_connection,
                    power_supply, output_signal, communication_protocol,
                    network_address, environmental_rating, temperature_rating,
                    pressure_rating, material_compatibility, hazardous_area_classification,
                    maintenance_interval, last_maintenance_date, next_maintenance_date, status
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_tools(self, cursor):
        """Populate tools"""
        print("  📊 Populating tools...")
        
        # Get production line IDs
        cursor.execute("SELECT line_id FROM production_lines LIMIT 200")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        tools_data = []
        tool_types = ['Hand Tool', 'Power Tool', 'Measuring Tool', 'Cutting Tool', 'Fixture']
        categories = ['Maintenance', 'Production', 'Quality', 'Safety']
        
        for i in range(SCALE_FACTORS['tools']):
            tools_data.append((
                f'TOOL{i+1:06d}',
                f'{random.choice(tool_types)} - {fake.word()}',
                random.choice(tool_types),
                random.choice(categories),
                random.choice(['DeWalt', 'Makita', 'Bosch', 'Snap-on', 'Mitutoyo']),
                f'Model-{random.randint(100, 999)}',
                f'SN{random.randint(100000, 999999)}',
                fake.date_between(start_date='-5y', end_date='-1m'),
                fake.date_between(start_date='+1m', end_date='+3y'),
                random.choice(['New', 'Good', 'Fair', 'Poor']),
                f'Tool Crib {random.randint(1, 10)}',
                fake.name() if random.random() > 0.5 else None,
                random.choice(['As Needed', 'Monthly', 'Quarterly', 'Annually']),
                fake.date_between(start_date='-90d', end_date='now'),
                round(random.uniform(10, 5000), 2),
                random.choice([True, False]),
                'Follow safety procedures',
                'Refer to manual',
                'Store in dry place',
                random.choice(line_ids) if line_ids else None,
                True
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(tools_data), batch_size):
            batch = tools_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO tools (
                    tool_number, tool_name, tool_type, tool_category, manufacturer,
                    model_number, serial_number, purchase_date, warranty_expiry,
                    tool_condition, location, assigned_to, maintenance_schedule,
                    last_maintenance_date, tool_cost, calibration_required,
                    safety_requirements, usage_instructions, storage_requirements,
                    production_line_id, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
    
    def _populate_conveyor_systems(self, cursor):
        """Populate conveyor systems"""
        print("  📊 Populating conveyor systems...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 300")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        conveyor_data = []
        conveyor_types = ['Belt', 'Roller', 'Chain', 'Screw', 'Pneumatic', 'Overhead']
        
        for i in range(SCALE_FACTORS['conveyor_systems']):
            conveyor_data.append((
                f'CONV{i+1:05d}',
                f'Conveyor System {i+1} - {random.choice(conveyor_types)}',
                random.choice(conveyor_types),
                round(random.uniform(5, 100), 2),
                round(random.uniform(0.5, 3.0), 2),
                round(random.uniform(0.1, 5.0), 2),
                round(random.uniform(100, 10000), 2),
                round(random.uniform(1, 50), 2),
                random.choice(['AC Motor', 'DC Motor', 'Servo Motor']),
                random.choice(['Rubber', 'PVC', 'Metal Mesh', 'Modular Plastic']),
                random.choice(['Steel Frame', 'Aluminum Frame', 'Stainless Steel']),
                random.choice(['PLC', 'VFD', 'Manual']),
                'Emergency stops, guards, sensors',
                'Regular lubrication and alignment checks',
                fake.date_between(start_date='-8y', end_date='-1y'),
                f'Production Floor Zone {chr(65 + random.randint(0, 9))}',
                random.choice(line_ids) if line_ids else None,
                random.choice(['Running', 'Stopped', 'Maintenance']),
                round(random.uniform(5, 50), 2),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO conveyor_systems (
                conveyor_number, conveyor_name, conveyor_type, length, width,
                speed, capacity, motor_power, drive_type, belt_material,
                support_structure, control_system, safety_features,
                maintenance_requirements, installation_date, location,
                production_line_id, operational_status, energy_consumption, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, conveyor_data)
    
    def _populate_storage_tanks(self, cursor):
        """Populate storage tanks"""
        print("  📊 Populating storage tanks...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 200")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        tank_data = []
        tank_types = ['Atmospheric', 'Pressure', 'Vacuum', 'Cryogenic']
        contents = ['Water', 'Oil', 'Chemical', 'Gas', 'Solvent', 'Coolant']
        
        for i in range(SCALE_FACTORS['storage_tanks']):
            tank_data.append((
                f'TANK{i+1:05d}',
                f'Storage Tank {i+1} - {random.choice(tank_types)}',
                random.choice(tank_types),
                round(random.uniform(100, 50000), 4),
                random.choice(['Carbon Steel', 'Stainless Steel', 'Fiberglass', 'Concrete']),
                f'{random.randint(1, 20)}m x {random.randint(1, 20)}m',
                round(random.uniform(0, 50), 2),
                f'-20°C to {random.randint(100, 300)}°C',
                random.choice(contents),
                round(random.uniform(10, 90), 2),
                'Pressure relief, overflow protection',
                random.choice(['Monthly', 'Quarterly', 'Annually']),
                fake.date_between(start_date='-6m', end_date='now'),
                random.choice(['Current', 'Expired', 'Pending Renewal']),
                f'Tank Farm {random.randint(1, 5)}',
                random.choice(line_ids) if line_ids else None,
                'Temperature and level monitoring',
                True,
                'Automatic shutdown procedures',
                True
            ))
        
        cursor.executemany("""
            INSERT INTO storage_tanks (
                tank_number, tank_name, tank_type, capacity, material,
                dimensions, pressure_rating, temperature_rating, contents,
                fill_level, safety_systems, inspection_schedule,
                last_inspection_date, certification_status, location,
                production_line_id, environmental_controls, leak_detection_system,
                emergency_procedures, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, tank_data)
    
    def _populate_pumps(self, cursor):
        """Populate pumps"""
        print("  📊 Populating pumps...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 400")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        pump_data = []
        pump_types = ['Centrifugal', 'Positive Displacement', 'Diaphragm', 'Gear', 'Peristaltic']
        
        for i in range(SCALE_FACTORS['pumps']):
            pump_data.append((
                f'PUMP{i+1:05d}',
                f'Pump {i+1} - {random.choice(pump_types)}',
                random.choice(pump_types),
                random.choice(['Grundfos', 'KSB', 'Sulzer', 'Flowserve', 'ITT']),
                f'Model-{random.randint(100, 999)}',
                round(random.uniform(1, 1000), 4),
                round(random.uniform(5, 500), 2),
                round(random.uniform(0.5, 100), 2),
                round(random.uniform(60, 95), 2),
                f'{random.randint(1, 12)}"',
                f'{random.randint(1, 10)}"',
                random.choice(['Cast Iron', 'Stainless Steel', 'Bronze']),
                random.choice(['Cast Iron', 'Stainless Steel', 'Carbon Steel']),
                random.choice(['Mechanical', 'Packing', 'Magnetic']),
                random.choice(['Direct', 'Belt', 'Coupling']),
                fake.date_between(start_date='-7y', end_date='-1y'),
                f'Pump House {random.randint(1, 5)}',
                random.choice(line_ids) if line_ids else None,
                random.choice(['Running', 'Standby', 'Maintenance']),
                random.choice(['Weekly', 'Monthly', 'Quarterly']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO pumps (
                pump_number, pump_name, pump_type, manufacturer, model_number,
                capacity, head, power_rating, efficiency, suction_size,
                discharge_size, impeller_material, casing_material, seal_type,
                drive_type, installation_date, location, production_line_id,
                operational_status, maintenance_schedule, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, pump_data)
    
    def _populate_valves(self, cursor):
        """Populate valves"""
        print("  📊 Populating valves...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 300")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        valve_data = []
        valve_types = ['Gate', 'Globe', 'Ball', 'Butterfly', 'Check', 'Control']
        
        for i in range(SCALE_FACTORS['valves']):
            valve_data.append((
                f'VALVE{i+1:06d}',
                f'Valve {i+1} - {random.choice(valve_types)}',
                random.choice(valve_types),
                f'{random.randint(1, 24)}"',
                random.choice(['150#', '300#', '600#', '900#']),
                random.choice(['Carbon Steel', 'Stainless Steel', 'Bronze', 'PVC']),
                random.choice(['Flanged', 'Threaded', 'Welded']),
                random.choice(['Manual', 'Pneumatic', 'Electric', 'Hydraulic']),
                random.choice(['On/Off', 'Throttling', 'Modulating']),
                round(random.uniform(0.1, 100), 4),
                f'-20°C to {random.randint(200, 500)}°C',
                random.choice(['Water', 'Steam', 'Oil', 'Gas', 'Chemical']),
                random.choice([True, False]),
                random.choice(['Open', 'Closed', 'Fail Safe']),
                fake.date_between(start_date='-6y', end_date='-1y'),
                f'Process Area {random.randint(1, 20)}',
                random.choice(line_ids) if line_ids else None,
                fake.date_between(start_date='-1y', end_date='now'),
                random.choice(['Monthly', 'Quarterly', 'Annually']),
                random.choice(['Operational', 'Maintenance', 'Replaced']),
                True
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(valve_data), batch_size):
            batch = valve_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO valves (
                    valve_number, valve_name, valve_type, size, pressure_class,
                    material, end_connections, actuator_type, control_type,
                    flow_coefficient, temperature_rating, service_medium,
                    position_feedback, fail_safe_position, installation_date,
                    location, production_line_id, calibration_date,
                    maintenance_schedule, operational_status, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
    
    def _populate_motors(self, cursor):
        """Populate motors"""
        print("  📊 Populating motors...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 400")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        motor_data = []
        motor_types = ['AC Induction', 'DC', 'Servo', 'Stepper', 'Synchronous']
        
        for i in range(SCALE_FACTORS['motors']):
            motor_data.append((
                f'MOTOR{i+1:06d}',
                f'Motor {i+1} - {random.choice(motor_types)}',
                random.choice(motor_types),
                round(random.uniform(0.5, 500), 2),
                random.choice(['220V', '380V', '440V', '480V', '690V']),
                round(random.uniform(1, 1000), 2),
                random.randint(750, 3600),
                random.choice(['IE1', 'IE2', 'IE3', 'IE4']),
                random.choice(['IP54', 'IP55', 'IP65']),
                random.choice(['TEFC', 'ODP', 'TENV']),
                random.choice(['Foot', 'Flange', 'C-Face']),
                random.choice(['Terminal Box', 'Conduit', 'Cable']),
                random.choice(['B', 'F', 'H']),
                random.choice(['S1', 'S2', 'S3', 'S6']),
                random.choice(['Siemens', 'ABB', 'WEG', 'Baldor', 'Leroy Somer']),
                f'Model-{random.randint(1000, 9999)}',
                f'SN{fake.uuid4()[:12]}',
                fake.date_between(start_date='-8y', end_date='-1y'),
                f'Motor Control Center {random.randint(1, 10)}',
                random.choice(line_ids) if line_ids else None,
                random.choice(['Running', 'Stopped', 'Maintenance']),
                True
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(motor_data), batch_size):
            batch = motor_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO motors (
                    motor_number, motor_name, motor_type, power_rating,
                    voltage_rating, current_rating, speed_rating, efficiency_class,
                    protection_class, cooling_method, mounting_type, connection_type,
                    insulation_class, duty_cycle, manufacturer, model_number,
                    serial_number, installation_date, location, production_line_id,
                    operational_status, is_active
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
    
    def _populate_robots(self, cursor):
        """Populate robots"""
        print("  📊 Populating robots...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 200")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        robot_data = []
        robot_types = ['Articulated', 'SCARA', 'Delta', 'Cartesian', 'Cylindrical']
        
        for i in range(SCALE_FACTORS['robots']):
            robot_data.append((
                f'ROBOT{i+1:05d}',
                f'Robot {i+1} - {random.choice(robot_types)}',
                random.choice(robot_types),
                random.choice(['KUKA', 'ABB', 'Fanuc', 'Yaskawa', 'Universal Robots']),
                f'Model-{random.randint(100, 999)}',
                round(random.uniform(5, 500), 2),
                round(random.uniform(0.5, 3.5), 2),
                random.randint(4, 7),
                round(random.uniform(0.01, 0.5), 6),
                f'Controller-{random.randint(100, 999)}',
                random.choice(['KRL', 'RAPID', 'AS', 'INFORM']),
                'Light curtains, emergency stops, collision detection',
                random.choice(['Gripper', 'Welder', 'Painting Gun', 'Camera']),
                random.choice([True, False]),
                fake.date_between(start_date='-5y', end_date='-1y'),
                f'Robot Cell {random.randint(1, 50)}',
                random.choice(line_ids) if line_ids else None,
                random.randint(0, 50000),
                random.choice(['Daily', 'Weekly', 'Monthly']),
                f'V{random.randint(1, 9)}.{random.randint(0, 9)}',
                random.choice(['Running', 'Stopped', 'Maintenance', 'Error']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO robots (
                robot_number, robot_name, robot_type, manufacturer, model_number,
                payload_capacity, reach, degrees_of_freedom, repeatability,
                controller_model, programming_language, safety_features,
                end_of_arm_tooling, vision_system, installation_date, location,
                production_line_id, operational_hours, maintenance_schedule,
                software_version, operational_status, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, robot_data)
    
    def _populate_agvs(self, cursor):
        """Populate AGVs"""
        print("  📊 Populating AGVs...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 100")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        agv_data = []
        agv_types = ['Forklift', 'Tugger', 'Unit Load', 'Pallet Jack', 'Assembly Line']
        
        for i in range(SCALE_FACTORS['agvs']):
            agv_data.append((
                f'AGV{i+1:04d}',
                f'AGV {i+1} - {random.choice(agv_types)}',
                random.choice(agv_types),
                random.choice(['Dematic', 'Seegrid', 'Mobile Industrial Robots', 'Aethon']),
                f'Model-{random.randint(100, 999)}',
                round(random.uniform(100, 5000), 2),
                random.choice(['Lithium-ion', 'Lead Acid', 'NiMH']),
                round(random.uniform(20, 200), 2),
                random.randint(1, 8),
                random.randint(6, 16),
                random.choice(['Laser', 'Vision', 'Magnetic', 'Wire Guidance']),
                random.choice(['WiFi', 'Bluetooth', '4G', '5G']),
                'Laser scanners, bumpers, cameras',
                f'{random.randint(1, 3)}m x {random.randint(1, 2)}m x {random.randint(1, 2)}m',
                round(random.uniform(200, 2000), 2),
                fake.date_between(start_date='-3y', end_date='-1m'),
                random.choice(['Active', 'Charging', 'Maintenance', 'Idle']),
                f'Station {random.randint(1, 100)}',
                random.choice(line_ids) if line_ids else None,
                f'V{random.randint(1, 5)}.{random.randint(0, 9)}',
                True
            ))
        
        cursor.executemany("""
            INSERT INTO agvs (
                agv_number, agv_name, agv_type, manufacturer, model_number,
                load_capacity, battery_type, battery_capacity, charging_time,
                operating_time, navigation_system, communication_protocol,
                safety_sensors, dimensions, weight, installation_date,
                operational_status, current_location, production_line_id,
                software_version, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, agv_data)
    
    def _populate_hmi_panels(self, cursor):
        """Populate HMI panels"""
        print("  📊 Populating HMI panels...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 400")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        hmi_data = []
        manufacturers = ['Siemens', 'Allen-Bradley', 'Schneider Electric', 'Mitsubishi', 'Omron']
        
        for i in range(SCALE_FACTORS['hmi_panels']):
            hmi_data.append((
                f'HMI{i+1:05d}',
                f'HMI Panel {i+1}',
                random.choice(manufacturers),
                f'Model-{random.randint(100, 999)}',
                random.choice(['7"', '10"', '12"', '15"', '19"']),
                random.choice(['800x600', '1024x768', '1280x800', '1920x1080']),
                True,
                random.choice(['Windows CE', 'Linux', 'Proprietary']),
                'Ethernet, USB, Serial',
                '24VDC',
                random.choice(['IP65', 'IP67']),
                '-10°C to 60°C',
                f'V{random.randint(1, 9)}.{random.randint(0, 9)}',
                fake.date_between(start_date='-4y', end_date='-1m'),
                f'Control Room {random.randint(1, 20)}',
                f'PLC{random.randint(1, 100)}',
                random.choice(line_ids) if line_ids else None,
                random.choice(['Operational', 'Maintenance', 'Offline']),
                random.choice(['Monthly', 'Quarterly']),
                True,
                True
            ))
        
        cursor.executemany("""
            INSERT INTO hmi_panels (
                hmi_number, hmi_name, manufacturer, model_number, screen_size,
                screen_resolution, touch_screen, operating_system, communication_ports,
                power_supply, protection_rating, operating_temperature,
                software_version, installation_date, location, connected_plc,
                production_line_id, operational_status, maintenance_schedule,
                user_access_control, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, hmi_data)
    
    def _populate_plcs(self, cursor):
        """Populate PLCs"""
        print("  📊 Populating PLCs...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 300")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        plc_data = []
        manufacturers = ['Siemens', 'Allen-Bradley', 'Schneider Electric', 'Mitsubishi', 'Omron']
        
        for i in range(SCALE_FACTORS['plcs']):
            plc_data.append((
                f'PLC{i+1:05d}',
                f'PLC {i+1}',
                random.choice(manufacturers),
                f'CPU-{random.randint(100, 999)}',
                random.choice(['S7-300', 'S7-400', 'S7-1200', 'S7-1500']),
                random.choice(['128KB', '256KB', '512KB', '1MB', '2MB']),
                random.randint(32, 512),
                'Ethernet, Profibus, Modbus',
                '24VDC',
                random.choice(['Step 7', 'RSLogix', 'Unity Pro', 'GX Works']),
                f'V{random.randint(1, 9)}.{random.randint(0, 9)}',
                True,
                'Analog I/O, Communication modules',
                fake.date_between(start_date='-6y', end_date='-1m'),
                f'Control Cabinet {random.randint(1, 50)}',
                f'192.168.{random.randint(1, 254)}.{random.randint(1, 254)}',
                random.choice(line_ids) if line_ids else None,
                random.choice(['Running', 'Stopped', 'Fault']),
                fake.date_between(start_date='-30d', end_date='now'),
                random.choice(['None', 'Hot Standby', 'Load Sharing']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO plcs (
                plc_number, plc_name, manufacturer, model_number, cpu_type,
                memory_size, input_output_count, communication_protocols,
                power_supply, programming_software, program_version,
                backup_battery, expansion_modules, installation_date,
                location, network_address, production_line_id,
                operational_status, last_program_update, redundancy_configuration, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, plc_data)
    
    def _populate_vfds(self, cursor):
        """Populate Variable Frequency Drives"""
        print("  📊 Populating VFDs...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 300")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        vfd_data = []
        manufacturers = ['ABB', 'Siemens', 'Schneider Electric', 'Danfoss', 'Yaskawa']
        
        for i in range(SCALE_FACTORS['variable_frequency_drives']):
            vfd_data.append((
                f'VFD{i+1:05d}',
                f'VFD {i+1}',
                random.choice(manufacturers),
                f'Model-{random.randint(100, 999)}',
                round(random.uniform(0.5, 200), 2),
                random.choice(['220V', '380V', '440V', '480V']),
                round(random.uniform(1, 400), 2),
                '0-60 Hz',
                random.choice(['V/f', 'Sensorless Vector', 'Closed Loop Vector']),
                'Overload, overvoltage, undervoltage',
                random.choice(['Modbus', 'Profibus', 'Ethernet']),
                random.choice(['LED', 'LCD', 'Keypad']),
                random.choice(['NEMA 1', 'NEMA 12', 'IP20', 'IP54']),
                random.choice(['Fan', 'Natural', 'Liquid']),
                fake.date_between(start_date='-5y', end_date='-1m'),
                f'MCC Panel {random.randint(1, 20)}',
                f'MOTOR{random.randint(1, 1000):06d}',
                random.choice(line_ids) if line_ids else None,
                'Accel time: 10s, Decel time: 8s',
                random.choice(['Running', 'Stopped', 'Fault']),
                True
            ))
        
        cursor.executemany("""
            INSERT INTO variable_frequency_drives (
                vfd_number, vfd_name, manufacturer, model_number, power_rating,
                voltage_rating, current_rating, frequency_range, control_method,
                protection_features, communication_interface, display_type,
                enclosure_type, cooling_method, installation_date, location,
                connected_motor, production_line_id, parameter_settings,
                operational_status, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, vfd_data)
    
    def _populate_work_orders(self, cursor):
        """Populate work orders with connection management"""
        print("  📊 Populating work orders...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 200")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        # Reduce scale for work orders to prevent timeout
        work_order_count = min(SCALE_FACTORS['work_orders'], 50000)  # Limit to 50K
        
        wo_headers = []
        
        for i in range(work_order_count):
            wo_number = f'WO{datetime.datetime.now().year}{i+1:08d}'
            
            wo_headers.append((
                wo_number,
                random.choice(['Production', 'Maintenance', 'Quality', 'Setup']),
                random.randint(1, 1000),
                random.choice(line_ids) if line_ids else None,
                random.randint(1, SCALE_FACTORS['plants']),
                round(random.uniform(100, 10000), 4),
                round(random.uniform(0, 9500), 4),
                random.choice(['EA', 'KG', 'L', 'M']),
                fake.date_time_between(start_date='-30d', end_date='+30d'),
                fake.date_time_between(start_date='-30d', end_date='+30d'),
                fake.date_time_between(start_date='-30d', end_date='+45d'),
                fake.date_time_between(start_date='-30d', end_date='+45d'),
                random.choice(['Created', 'Released', 'In Progress', 'Completed', 'Cancelled']),
                random.choice(['High', 'Normal', 'Low']),
                random.randint(1, 500),
                f'CC{random.randint(1000, 9999)}',
                f'RT{random.randint(100, 999)}',
                f'BOM{random.randint(1000, 9999)}',
                True
            ))
        
        # Insert headers in smaller batches with progress tracking
        batch_size = 1000  # Smaller batch size
        total_batches = len(wo_headers) // batch_size + (1 if len(wo_headers) % batch_size else 0)
        
        for batch_num, i in enumerate(range(0, len(wo_headers), batch_size)):
            batch = wo_headers[i:i+batch_size]
            
            try:
                cursor.executemany("""
                    INSERT INTO work_order_header (
                        work_order_number, work_order_type, product_id, production_line_id,
                        plant_id, planned_quantity, actual_quantity, quantity_unit,
                        planned_start_date, actual_start_date, planned_end_date,
                        actual_end_date, work_order_status, priority, responsible_person_id,
                        cost_center, routing_number, bill_of_materials, is_active
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, batch)
                
                # Commit after each batch
                self.conn.commit()
                
                if batch_num % 10 == 0:  # Progress every 10 batches
                    print(f"    • Inserted {(batch_num + 1) * batch_size:,} work order headers...")
                    
            except Exception as e:
                print(f"    ⚠️  Error inserting batch {batch_num}: {e}")
                # Reconnect if connection lost
                self.connect()
                cursor = self.conn.cursor()
        
        # Populate operations with even smaller batches
        print("    📊 Populating work order operations...")
        wo_operations = []
        
        for i in range(min(work_order_count, 10000)):  # Limit operations
            num_operations = random.randint(2, 4)  # Fewer operations per WO
            for op_num in range(num_operations):
                wo_operations.append((
                    i + 1,
                    f'{(op_num + 1) * 10}',
                    f'Operation {op_num + 1}: {fake.word()}',
                    f'WC{random.randint(100, 999)}',
                    random.randint(1, 1000),
                    fake.date_time_between(start_date='-30d', end_date='+30d'),
                    fake.date_time_between(start_date='-30d', end_date='+30d'),
                    fake.date_time_between(start_date='-30d', end_date='+35d'),
                    fake.date_time_between(start_date='-30d', end_date='+35d'),
                    round(random.uniform(0.5, 4), 2),
                    round(random.uniform(1, 20), 2),
                    round(random.uniform(1, 16), 2),
                    random.choice(['Pending', 'In Progress', 'Completed']),
                    True,
                    random.randint(1, 200)
                ))
        
        # Insert operations in small batches
        batch_size = 500
        for i in range(0, len(wo_operations), batch_size):
            batch = wo_operations[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO work_order_operations (
                    work_order_id, operation_number, operation_description, work_center,
                    machine_id, planned_start, actual_start, planned_end, actual_end,
                    setup_time, run_time, labor_hours, operation_status,
                    quality_check_required, operator_id
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
            self.conn.commit()

    def _populate_quality_inspections(self, cursor):
        """Populate quality inspections"""
        print("  📊 Populating quality inspections...")
        
        inspection_headers = []
        inspection_results = []
        
        for i in range(SCALE_FACTORS['quality_inspections']):
            inspection_number = f'QI{datetime.datetime.now().year}{i+1:06d}'
            batch_number = f'BATCH{random.randint(100000, 999999)}'  # Generate batch number

            inspection_headers.append((
                inspection_number,
                random.choice(['Incoming', 'In-Process', 'Final', 'Audit']),
                f'WO{random.randint(100000, 999999)}',
                random.randint(1, 1000),
                batch_number,  # ADD THIS MISSING FIELD
                fake.date_time_between(start_date='-60d', end_date='now'),
                random.randint(1, 100),
                random.choice(['Pending', 'In Progress', 'Completed']),
                random.choice(['MIL-STD', 'AQL 2.5', 'Zero Defects']),
                random.randint(5, 100),
                'Dimensional and visual inspection',
                random.choice(['Pass', 'Fail', 'Conditional']),
                fake.text(max_nb_chars=200)
            ))
            
            # Create 3-8 test results per inspection
            num_tests = random.randint(3, 8)
            for test_num in range(num_tests):
                spec_min = round(random.uniform(0, 50), 6)
                spec_max = spec_min + round(random.uniform(5, 20), 6)
                actual = round(random.uniform(spec_min - 2, spec_max + 2), 6)
                
                inspection_results.append((
                    i + 1,  # inspection_id
                    random.choice(['Dimension', 'Weight', 'Hardness', 'Surface Finish']),
                    random.choice(['Caliper', 'Micrometer', 'CMM', 'Gauge']),
                    spec_min,
                    spec_max,
                    actual,
                    random.choice(['mm', 'kg', 'HRC', 'Ra']),
                    'Pass' if spec_min <= actual <= spec_max else 'Fail',
                    abs(actual - (spec_min + spec_max) / 2),
                    f'EQ{random.randint(1000, 9999)}'  # ADD test_equipment field
                ))
        
        # Insert headers
        cursor.executemany("""
            INSERT INTO quality_inspection_header (
                inspection_number, inspection_type, work_order_number,
                material_id, batch_number, inspection_date, inspector_id,
                inspection_status, sampling_plan, sample_size,
                acceptance_criteria, overall_result, comments
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, inspection_headers)
        
        # Insert results
        batch_size = 10000
        for i in range(0, len(inspection_results), batch_size):
            batch = inspection_results[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO quality_inspection_results (
                    inspection_id, test_parameter, test_method, specification_min,
                    specification_max, actual_value, unit_of_measure,
                    test_result, deviation, test_equipment
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)
    
    def _populate_stock_on_hand(self, cursor):
        """Populate stock on hand"""
        print("  📊 Populating stock on hand...")
        
        stock_data = []
        
        for i in range(SCALE_FACTORS['stock_on_hand']):  
            available_qty = round(random.uniform(10, 5000), 4)
            reserved_qty = round(available_qty * random.uniform(0, 0.3), 4)
            blocked_qty = round(available_qty * random.uniform(0, 0.1), 4)
            
            stock_data.append((
                random.randint(1, 1000),
                f'LOC-{random.randint(1, 1000)}',
                f'BATCH{random.randint(100000, 999999)}',
                available_qty,
                reserved_qty,
                blocked_qty,
                random.choice(['KG', 'L', 'EA', 'BOX']),
                fake.date_between(start_date='+30d', end_date='+2y') if random.random() > 0.7 else None,
                random.choice(['Released', 'Blocked', 'Quarantine']),
                fake.date_between(start_date='-30d', end_date='now'),
                fake.date_between(start_date='-7d', end_date='now'),
                round(available_qty * random.uniform(10, 100), 2)
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(stock_data), batch_size):
            batch = stock_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO stock_on_hand (
                    material_id, location_id, batch_number, quantity_available,
                    quantity_reserved, quantity_blocked, unit_of_measure,
                    expiry_date, quality_status, last_receipt_date,
                    last_issue_date, value_available
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_warehouse_operations(self, cursor):
        """Populate warehouse operations"""
        print("  📊 Populating warehouse operations...")
        
        operations_data = []
        operation_types = ['Receiving', 'Put Away', 'Picking', 'Packing', 'Shipping', 'Cycle Count']
        
        for i in range(SCALE_FACTORS['warehouse_operations']):
            operation_number = f'WO{datetime.datetime.now().year}{i+1:08d}'
            
            operations_data.append((
                operation_number,
                random.choice(operation_types),
                random.randint(1, 10),
                fake.date_time_between(start_date='-30d', end_date='now'),
                random.randint(1, 200),
                f'LOC-{random.randint(1, 1000)}',
                f'LOC-{random.randint(1, 1000)}',
                random.randint(1, 1000),
                round(random.uniform(1, 1000), 4),
                random.choice(['KG', 'L', 'EA', 'BOX']),
                f'PALLET-{random.randint(1000, 9999)}',
                random.choice(['Forklift', 'Hand Truck', 'Conveyor']),
                round(random.uniform(5, 120), 2),
                f'DOC{random.randint(100000, 999999)}',
                random.choice(['Completed', 'In Progress', 'Pending'])
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(operations_data), batch_size):
            batch = operations_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO warehouse_operations (
                    operation_number, operation_type, warehouse_id, operation_date,
                    operator_id, from_location, to_location, material_id,
                    quantity, unit_of_measure, handling_unit, equipment_used,
                    duration_minutes, reference_document, status
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_shipping_documentation(self, cursor):
        """Populate shipping documentation"""
        print("  📊 Populating shipping documentation...")
        
        shipping_data = []
        
        for i in range(SCALE_FACTORS['shipping_documentation']):
            shipment_number = f'SHIP{datetime.datetime.now().year}{i+1:08d}'
            ship_date = fake.date_between(start_date='-90d', end_date='now')
            
            shipping_data.append((
                shipment_number,
                random.choice(['Bill of Lading', 'Packing List', 'Commercial Invoice', 'Export Declaration']),
                f'SO{random.randint(100000, 999999)}',
                random.randint(1, 1000),
                fake.address(),
                fake.company(),
                f'TRK{fake.numerify("############")}',
                ship_date,
                ship_date + datetime.timedelta(days=random.randint(1, 7)),
                ship_date + datetime.timedelta(days=random.randint(1, 10)) if random.random() > 0.3 else None,
                random.randint(1, 50),
                round(random.uniform(50, 5000), 4),
                round(random.uniform(1, 100), 4),
                round(random.uniform(100, 2000), 2),
                round(random.uniform(1000, 50000), 2),
                'Handle with care' if random.random() > 0.8 else None,
                random.choice(['In Transit', 'Delivered', 'Pending']),
                random.choice([True, False])
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(shipping_data), batch_size):
            batch = shipping_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO shipping_documentation (
                    shipment_number, document_type, sales_order_number, customer_id,
                    ship_to_address, carrier_name, tracking_number, ship_date,
                    expected_delivery, actual_delivery, number_of_packages,
                    total_weight, total_volume, freight_cost, insurance_value,
                    special_instructions, delivery_status, pod_received
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_kpi_metrics(self, cursor):
        """Populate KPI metrics"""
        print("  📊 Populating KPI metrics...")
        
        kpi_data = []
        kpi_names = ['OEE', 'Yield', 'Cycle Time', 'First Pass Yield', 'Defect Rate', 'Downtime %', 'Energy Efficiency']
        categories = ['Production', 'Quality', 'Maintenance', 'Safety', 'Environmental']
        
        for i in range(SCALE_FACTORS['kpi_metrics']):
            target_value = round(random.uniform(80, 100), 4)
            actual_value = round(target_value * random.uniform(0.85, 1.05), 4)
            
            kpi_data.append((
                random.choice(kpi_names),
                random.choice(categories),
                fake.date_between(start_date='-1y', end_date='now'),
                random.choice(['Daily', 'Weekly', 'Monthly']),
                random.choice(['Line', 'Plant', 'Equipment']),
                f'{random.randint(1, 1000)}',
                target_value,
                actual_value,
                random.choice(['%', 'Hours', 'Count', 'Rate']),
                round((actual_value / target_value * 100) if target_value > 0 else 0, 2),
                random.choice(['Improving', 'Declining', 'Stable']),
                round(random.uniform(70, 110), 4),
                round(random.uniform(90, 105), 4),
                fake.text(max_nb_chars=100)
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(kpi_data), batch_size):
            batch = kpi_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO kpi_metrics (
                    kpi_name, kpi_category, measurement_date, measurement_period,
                    entity_type, entity_id, target_value, actual_value,
                    unit_of_measure, performance_percentage, trend,
                    ytd_average, best_in_class, comments
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_compliance_tracking(self, cursor):
        """Populate compliance tracking"""
        print("  📊 Populating compliance tracking...")
        
        compliance_data = []
        compliance_types = ['Environmental', 'Safety', 'Quality', 'Financial', 'Regulatory']
        standards = ['ISO14001', 'ISO45001', 'ISO9001', 'SOX', 'FDA', 'EPA']
        
        for i in range(SCALE_FACTORS['compliance_tracking']):
            compliance_data.append((
                random.choice(compliance_types),
                random.choice(standards),
                fake.text(max_nb_chars=200),
                random.choice(['Equipment', 'Process', 'Document']),
                f'{random.randint(1, 1000)}',
                fake.date_between(start_date='-1y', end_date='now'),
                random.randint(1, 100),
                random.choice(['Compliant', 'Non-Compliant', 'Partially Compliant']),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                fake.date_between(start_date='+30d', end_date='+180d'),
                fake.date_between(start_date='-30d', end_date='now') if random.random() > 0.4 else None,
                f'Evidence folder {random.randint(1, 100)}',
                fake.date_between(start_date='+180d', end_date='+365d')
            ))
        
        cursor.executemany("""
            INSERT INTO compliance_tracking (
                compliance_type, regulation_standard, requirement_description,
                entity_type, entity_id, assessment_date, assessor_id,
                compliance_status, findings, corrective_actions, due_date,
                completion_date, evidence_location, next_assessment_date
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, compliance_data)

    def _populate_cost_tracking(self, cursor):
        """Populate cost tracking"""
        print("  📊 Populating cost tracking...")
        
        cost_data = []
        cost_objects = ['Work Order', 'Production Line', 'Product', 'Equipment']
        cost_elements = ['Material', 'Labor', 'Overhead', 'Energy', 'Maintenance']
        
        for i in range(SCALE_FACTORS['cost_tracking']):
            planned_cost = round(random.uniform(1000, 100000), 2)
            actual_cost = round(planned_cost * random.uniform(0.85, 1.15), 2)
            variance = actual_cost - planned_cost
            
            cost_data.append((
                random.choice(cost_objects),
                f'{random.randint(1, 10000)}',  
                random.choice(cost_elements),
                random.choice(['Direct', 'Indirect', 'Fixed', 'Variable']),
                datetime.datetime.now().year,
                random.randint(1, 12),
                planned_cost,
                actual_cost,
                variance,
                round((variance / planned_cost * 100) if planned_cost > 0 else 0, 2),
                round(random.uniform(100, 10000), 4),
                round(random.uniform(1, 100), 4),
                'USD',
                f'CC{random.randint(1000, 9999)}',
                f'GL{random.randint(1000, 9999)}'
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(cost_data), batch_size):
            batch = cost_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO cost_tracking (
                    cost_object_type, cost_object_id, cost_element, cost_category,
                    period_year, period_month, planned_cost, actual_cost,
                    variance, variance_percentage, quantity_base, rate_per_unit,
                    currency, cost_center, gl_account
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_downtime_tracking(self, cursor):
        """Populate downtime tracking"""
        print("  📊 Populating downtime tracking...")
        
        cursor.execute("SELECT machine_id FROM production_machines LIMIT 1000")
        equipment_ids = [row[0] for row in cursor.fetchall()]
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 200")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        downtime_data = []
        categories = ['Mechanical', 'Electrical', 'Material', 'Quality', 'Changeover']
        reasons = ['Equipment Failure', 'Material Shortage', 'Quality Issue', 'Setup/Changeover', 'Operator Break']
        
        for i in range(SCALE_FACTORS['downtime_tracking']):
            start_time = fake.date_time_between(start_date='-30d', end_date='now')
            duration = round(random.uniform(5, 480), 2)
            end_time = start_time + datetime.timedelta(minutes=duration)
            
            downtime_data.append((
                random.choice(equipment_ids) if equipment_ids else None,
                random.choice(line_ids) if line_ids else None,
                start_time,
                end_time,
                duration,
                random.choice(categories),
                random.choice(reasons),
                fake.text(max_nb_chars=200),
                random.choice(['High', 'Medium', 'Low']),
                round(random.uniform(10, 5000), 4),
                random.randint(1, 200),
                random.randint(1, 50),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150)
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(downtime_data), batch_size):
            batch = downtime_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO downtime_tracking (
                    equipment_id, production_line_id, downtime_start, downtime_end,
                    duration_minutes, downtime_category, downtime_reason,
                    detailed_description, impact_level, production_loss,
                    operator_id, technician_id, resolution_action, preventive_action
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_equipment_utilization(self, cursor):
        """Populate equipment utilization"""
        print("  📊 Populating equipment utilization...")
        
        cursor.execute("SELECT machine_id FROM production_machines LIMIT 1000")
        equipment_ids = [row[0] for row in cursor.fetchall()]
        
        utilization_data = []
        
        for i in range(SCALE_FACTORS['equipment_utilization']):
            planned_hours = round(random.uniform(8, 24), 2)
            available_hours = round(planned_hours * random.uniform(0.90, 1.0), 2)
            running_hours = round(available_hours * random.uniform(0.70, 0.95), 2)
            idle_hours = available_hours - running_hours
            maintenance_hours = round(random.uniform(0, 2), 2)
            breakdown_hours = round(random.uniform(0, 1), 2)
            changeover_hours = round(random.uniform(0, 2), 2)
            
            utilization_data.append((
                random.choice(equipment_ids) if equipment_ids else None,
                random.choice(['Machine', 'Robot', 'Conveyor', 'Pump']),
                fake.date_between(start_date='-90d', end_date='now'),
                random.choice(['Day', 'Night', 'Swing']),
                planned_hours,
                available_hours,
                running_hours,
                idle_hours,
                maintenance_hours,
                breakdown_hours,
                changeover_hours,
                round((running_hours / available_hours * 100) if available_hours > 0 else 0, 2),
                round(random.uniform(70, 95), 2),
                random.randint(0, 5000),
                random.randint(0, 100)
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(utilization_data), batch_size):
            batch = utilization_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO equipment_utilization (
                    equipment_id, equipment_type, utilization_date, shift,
                    planned_hours, available_hours, running_hours, idle_hours,
                    maintenance_hours, breakdown_hours, changeover_hours,
                    utilization_percentage, efficiency_percentage, production_count, reject_count
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_shift_schedules(self, cursor):
        """Populate shift schedules"""
        print("  📊 Populating shift schedules...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 200")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        schedule_data = []
        shifts = [
            ('Day', '06:00:00', '14:00:00'),
            ('Night', '22:00:00', '06:00:00'),
            ('Swing', '14:00:00', '22:00:00')
        ]
        
        for i in range(SCALE_FACTORS['shift_schedules']):
            shift_name, start_time, end_time = random.choice(shifts)
            
            schedule_data.append((
                random.randint(1, 25),
                random.choice(line_ids) if line_ids else None,
                fake.date_between(start_date='-30d', end_date='+30d'),
                shift_name,
                start_time,
                end_time,
                30,
                round(random.uniform(7, 8), 2),
                random.randint(1, 50),
                random.randint(8, 25),
                random.randint(2, 8),
                f'WO{random.randint(100000, 999999)}, WO{random.randint(100000, 999999)}',
                'Standard production schedule'
            ))
        
        cursor.executemany("""
            INSERT INTO shift_schedule (
                plant_id, production_line_id, shift_date, shift_name,
                shift_start_time, shift_end_time, break_minutes,
                planned_production_hours, supervisor_id, operator_count,
                helper_count, work_orders, special_instructions
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, schedule_data)

    def _populate_change_management(self, cursor):
        """Populate change management"""
        print("  📊 Populating change management...")
        
        change_data = []
        change_types = ['Process', 'Equipment', 'Software', 'Procedure', 'Organization']
        categories = ['Major', 'Minor', 'Emergency', 'Standard']
        
        for i in range(SCALE_FACTORS['change_management']):
            change_number = f'CHG{datetime.datetime.now().year}{i+1:06d}'
            request_date = fake.date_between(start_date='-1y', end_date='now')
            
            change_data.append((
                change_number,
                random.choice(change_types),
                random.choice(categories),
                random.randint(1, 200),
                request_date,
                random.choice(['High', 'Medium', 'Low']),
                fake.text(max_nb_chars=200),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                'Production, Quality, Safety',
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                random.choice(['Pending', 'Approved', 'Rejected', 'Implemented']),
                random.randint(1, 50),
                request_date + datetime.timedelta(days=random.randint(1, 30)),
                request_date + datetime.timedelta(days=random.randint(30, 90)),
                request_date + datetime.timedelta(days=random.randint(90, 120)) if random.random() > 0.3 else None,
                'Change implemented successfully'
            ))
        
        cursor.executemany("""
            INSERT INTO change_management (
                change_number, change_type, change_category, requested_by,
                request_date, priority, description, justification,
                impact_assessment, affected_areas, implementation_plan,
                risk_assessment, approval_status, approved_by, approval_date,
                implementation_date, completion_date, verification_results
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, change_data)

    def _populate_process_control(self, cursor):
        """Populate process control loops"""
        print("  📊 Populating process control loops...")
        
        cursor.execute("SELECT sensor_id FROM sensors WHERE sensor_type IN ('Temperature', 'Pressure', 'Flow') LIMIT 1000")
        sensor_ids = [row[0] for row in cursor.fetchall()]
        
        control_data = []
        control_types = ['PID', 'Cascade', 'Feedforward', 'Override', 'Ratio']
        
        for i in range(SCALE_FACTORS['process_control_loops']):
            loop_tag = f'LC-{i+1:05d}'
            
            control_data.append((
                loop_tag,
                f'Control loop for {fake.word()}',
                random.choice(control_types),
                random.choice(['Temperature', 'Pressure', 'Flow', 'Level', 'pH']),
                round(random.uniform(20, 200), 6),
                random.choice(['Auto', 'Manual', 'Cascade']),
                f'P:{random.uniform(0.1, 10):.2f}, I:{random.uniform(0.01, 1):.3f}, D:{random.uniform(0, 0.1):.3f}',
                random.choice(sensor_ids) if sensor_ids else None,
                random.randint(1, 1000),
                'High/Low alarms configured',
                fake.date_between(start_date='-1y', end_date='now'),
                random.randint(1, 50),
                'Stable control performance'
            ))
        
        cursor.executemany("""
            INSERT INTO process_control_loops (
                loop_tag, loop_description, control_type, process_variable,
                setpoint, control_mode, pid_parameters, input_sensor_id,
                output_device_id, alarm_settings, tuning_date, tuned_by,
                performance_metrics
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, control_data)

    def _populate_alarms(self, cursor):
        """Populate alarm management"""
        print("  📊 Populating alarm management...")
        
        cursor.execute("SELECT machine_id FROM production_machines LIMIT 500")
        equipment_ids = [row[0] for row in cursor.fetchall()]
        
        alarm_data = []
        alarm_types = ['Process', 'Equipment', 'Safety', 'Quality', 'Communication']
        priorities = ['Critical', 'High', 'Medium', 'Low']
        
        for i in range(SCALE_FACTORS['alarm_management']):
            occurrence_time = fake.date_time_between(start_date='-30d', end_date='now')
            ack_time = occurrence_time + datetime.timedelta(minutes=random.randint(1, 30))
            resolution_time = ack_time + datetime.timedelta(minutes=random.randint(5, 120))
            
            alarm_data.append((
                f'ALM-{i+1:08d}',
                f'Alarm: {fake.word()} out of range',
                random.choice(alarm_types),
                random.choice(priorities),
                random.choice(equipment_ids) if equipment_ids else None,
                f'Area {random.randint(1, 20)}',
                round(random.uniform(50, 200), 6),
                random.choice(['>', '<', '=', '<>']),
                occurrence_time,
                ack_time,
                random.randint(1, 100),
                resolution_time,
                random.randint(1, 50),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                round((resolution_time - occurrence_time).total_seconds() / 60, 2)
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(alarm_data), batch_size):
            batch = alarm_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO alarm_management (
                    alarm_tag, alarm_description, alarm_type, priority,
                    equipment_id, process_area, trigger_value, trigger_condition,
                    occurrence_time, acknowledgment_time, acknowledged_by,
                    resolution_time, resolved_by, root_cause, action_taken,
                    duration_minutes
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_spc_charts(self, cursor):
        """Populate SPC control charts"""
        print("  📊 Populating SPC control charts...")
        
        spc_data = []
        parameters = ['Dimension', 'Weight', 'Hardness', 'Surface Finish', 'Temperature']
        
        for i in range(SCALE_FACTORS['spc_control_charts']):
            center_line = round(random.uniform(50, 150), 6)
            ucl = round(center_line + random.uniform(5, 15), 6)
            lcl = round(center_line - random.uniform(5, 15), 6)
            avg_value = round(random.uniform(lcl, ucl), 6)
            
            spc_data.append((
                f'SPC Chart {i+1}',
                random.choice(parameters),
                random.randint(1, 1000),
                fake.date_between(start_date='-90d', end_date='now'),
                random.randint(1, 50),
                random.randint(5, 25),
                f'{[round(random.uniform(lcl, ucl), 2) for _ in range(random.randint(5, 25))]}',
                avg_value,
                round(random.uniform(5, 20), 6),
                round(random.uniform(2, 8), 6),
                ucl,
                lcl,
                center_line,
                avg_value > ucl or avg_value < lcl,
                'Rule 1: Point beyond control limits' if avg_value > ucl or avg_value < lcl else None,
                random.randint(1, 100)
            ))
        
        cursor.executemany("""
            INSERT INTO spc_control_charts (
                chart_name, process_parameter, product_id, measurement_date,
                sample_number, sample_size, measurement_values, average_value,
                range_value, std_deviation, ucl, lcl, center_line,
                out_of_control, violation_rules, operator_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, spc_data)

    def _populate_calibrations(self, cursor):
        """Populate calibration management"""
        print("  📊 Populating calibration management...")
        
        cursor.execute("SELECT machine_id FROM production_machines LIMIT 1000")
        equipment_ids = [row[0] for row in cursor.fetchall()]
        
        calibration_data = []
        cal_types = ['Pressure', 'Temperature', 'Flow', 'Dimensional', 'Electrical']
        
        for i in range(SCALE_FACTORS['calibration_management']):
            cal_date = fake.date_between(start_date='-1y', end_date='now')
            next_due = cal_date + datetime.timedelta(days=random.randint(90, 365))
            
            calibration_data.append((
                random.choice(equipment_ids) if equipment_ids else None,
                random.choice(cal_types),
                cal_date,
                next_due,
                random.randint(1, 50),
                f'CERT{random.randint(100000, 999999)}',
                f'STD{random.randint(1000, 9999)}',
                random.choice(['Within Tolerance', 'Out of Tolerance']),
                random.choice(['Within Tolerance', 'Adjusted to Tolerance']),
                'Multiple measurement points verified',
                round(random.uniform(0.01, 1.0), 6),
                random.choice(['Pass', 'Fail']),
                'Calibration completed successfully',
                round(random.uniform(100, 2000), 2),
                fake.company() if random.random() > 0.5 else None
            ))
        
        cursor.executemany("""
            INSERT INTO calibration_management (
                equipment_id, calibration_type, calibration_date, next_due_date,
                performed_by, certificate_number, standard_used, as_found_condition,
                as_left_condition, calibration_points, uncertainty, pass_fail,
                corrective_action, cost, external_vendor
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, calibration_data)

    def _populate_supplier_performance(self, cursor):
        """Populate supplier performance"""
        print("  📊 Populating supplier performance...")
        
        performance_data = []
        
        for i in range(SCALE_FACTORS['supplier_performance']):
            total_orders = random.randint(10, 500)
            on_time_deliveries = random.randint(int(total_orders * 0.7), total_orders)
            
            performance_data.append((
                random.randint(1, 1000),
                random.choice(['Monthly', 'Quarterly', 'Annual']),
                fake.date_between(start_date='-1y', end_date='now'),
                round(random.uniform(70, 100), 2),
                round(random.uniform(75, 100), 2),
                round(random.uniform(80, 100), 2),
                round(random.uniform(70, 95), 2),
                round(random.uniform(75, 95), 2),
                total_orders,
                on_time_deliveries,
                random.randint(0, int(total_orders * 0.1)),
                random.randint(0, int(total_orders * 0.05)),
                round(random.uniform(10000, 5000000), 2),
                fake.text(max_nb_chars=200),
                random.randint(1, 100)
            ))
        
        cursor.executemany("""
            INSERT INTO supplier_performance (
                supplier_id, evaluation_period, evaluation_date, quality_rating,
                delivery_rating, service_rating, price_rating, overall_rating,
                total_orders, on_time_deliveries, quality_issues,
                corrective_actions, total_spend, comments, evaluated_by
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, performance_data)

    def _populate_production_scheduling(self, cursor):
        """Populate production scheduling"""
        print("  📊 Populating production scheduling...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 200")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        schedule_data = []
        
        for i in range(SCALE_FACTORS['production_scheduling']):
            schedule_date = fake.date_between(start_date='-30d', end_date='+30d')
            start_time = fake.date_time_between_dates(
                datetime_start=datetime.datetime.combine(schedule_date, datetime.time(6, 0)),
                datetime_end=datetime.datetime.combine(schedule_date, datetime.time(20, 0))
            )
            end_time = start_time + datetime.timedelta(hours=random.randint(2, 8))
            
            schedule_data.append((
                schedule_date,
                random.choice(line_ids) if line_ids else None,
                random.choice(['Day', 'Night', 'Swing']),
                random.randint(1, 1000),
                f'WO{random.randint(100000, 999999)}',
                random.randint(1, 100),
                start_time,
                end_time,
                round(random.uniform(100, 5000), 4),
                round(random.uniform(30, 120), 2),
                round(random.uniform(60, 480), 2),
                f'Product {random.randint(1, 100)}',
                f'Product {random.randint(1, 100)}',
                random.choice(['High', 'Medium', 'Low']),
                random.choice(['Scheduled', 'In Progress', 'Completed'])
            ))
        
        cursor.executemany("""
            INSERT INTO production_scheduling (
                schedule_date, production_line_id, shift, product_id,
                work_order_number, sequence_number, planned_start_time,
                planned_end_time, planned_quantity, setup_time_minutes,
                run_time_minutes, changeover_from, changeover_to,
                priority, schedule_status
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, schedule_data)

    def _populate_waste_management(self, cursor):
        """Populate waste management"""
        print("  📊 Populating waste management...")
        
        waste_data = []
        waste_types = ['Solid', 'Liquid', 'Gas', 'Mixed', 'Recyclable']
        categories = ['Hazardous', 'Non-Hazardous', 'Recyclable', 'Organic']
        
        for i in range(SCALE_FACTORS['waste_management']):
            waste_data.append((
                random.choice(waste_types),
                random.choice(categories),
                f'Process {random.randint(1, 100)}',
                random.randint(1, 50000),
                fake.date_between(start_date='-90d', end_date='now'),
                round(random.uniform(1, 1000), 4),
                random.choice(['KG', 'L', 'M3']),
                random.choice([True, False]),
                random.choice(['Landfill', 'Incineration', 'Recycling', 'Treatment']),
                fake.company(),
                round(random.uniform(50, 5000), 2),
                fake.date_between(start_date='-30d', end_date='now'),
                f'MAN{random.randint(100000, 999999)}',
                'EPA, DOT regulations'
            ))
        
        cursor.executemany("""
            INSERT INTO waste_management (
                waste_type, waste_category, source_process, work_order_id,
                generation_date, quantity, unit_of_measure, hazardous,
                disposal_method, disposal_vendor, disposal_cost,
                disposal_date, manifest_number, regulatory_compliance
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, waste_data)

    def _populate_training_matrix(self, cursor):
        """Populate training matrix"""
        print("  📊 Populating training matrix...")
        
        training_data = []
        skill_categories = ['Technical', 'Safety', 'Quality', 'Leadership', 'Compliance']
        skill_names = ['Machine Operation', 'Safety Procedures', 'Quality Control', 'Team Leadership', 'GMP']
        levels = ['Beginner', 'Intermediate', 'Advanced', 'Expert']
        
        for i in range(SCALE_FACTORS['training_matrix']):
            training_data.append((
                random.randint(1, 1000),
                random.choice(skill_categories),
                random.choice(skill_names),
                random.choice(levels),
                random.choice(levels),
                random.choice([True, False]),
                f'Training plan for {fake.word()}',
                fake.date_between(start_date='+30d', end_date='+365d'),
                fake.date_between(start_date='-90d', end_date='now'),
                random.randint(1, 100),
                random.choice([True, False]),
                random.choice(['Current', 'Expired', 'Pending']),
                fake.date_between(start_date='+30d', end_date='+2y') if random.random() > 0.3 else None,
                fake.text(max_nb_chars=100)
            ))
        
        cursor.executemany("""
            INSERT INTO training_matrix (
                employee_id, skill_category, skill_name, required_level,
                current_level, gap_identified, training_plan, target_date,
                last_assessment_date, assessed_by, certification_required,
                certification_status, certification_expiry, comments
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, training_data)

    def _populate_customer_complaints(self, cursor):
        """Populate customer complaints"""
        print("  📊 Populating customer complaints...")
        
        complaint_data = []
        complaint_types = ['Quality', 'Delivery', 'Service', 'Documentation', 'Packaging']
        severities = ['Critical', 'Major', 'Minor']
        
        for i in range(SCALE_FACTORS['customer_complaints']):
            complaint_number = f'COMP{datetime.datetime.now().year}{i+1:06d}'
            complaint_date = fake.date_between(start_date='-1y', end_date='now')
            
            complaint_data.append((
                complaint_number,
                random.randint(1, 1000),
                complaint_date,
                random.randint(1, 1000),
                f'BATCH{random.randint(100000, 999999)}',
                f'ORD{random.randint(100000, 999999)}',
                random.choice(complaint_types),
                random.choice(severities),
                fake.text(max_nb_chars=200),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                complaint_date + datetime.timedelta(days=random.randint(1, 7)),
                complaint_date + datetime.timedelta(days=random.randint(7, 30)),
                random.choice(['Satisfied', 'Partially Satisfied', 'Unsatisfied']),
                round(random.uniform(500, 10000), 2),
                random.randint(1, 100),
                random.choice(['Open', 'In Progress', 'Closed'])
            ))
        
        cursor.executemany("""
            INSERT INTO customer_complaints (
                complaint_number, customer_id, complaint_date, product_id,
                batch_number, order_number, complaint_type, severity,
                description, investigation_findings, root_cause,
                corrective_action, preventive_action, response_date,
                resolution_date, customer_satisfaction, cost_of_complaint,
                handled_by, status
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, complaint_data)

    def _populate_innovation_projects(self, cursor):
        """Populate innovation projects"""
        print("  📊 Populating innovation projects...")
        
        innovation_data = []
        project_types = ['Process Improvement', 'Product Development', 'Technology', 'Automation', 'Sustainability']
        categories = ['Cost Reduction', 'Quality Improvement', 'Efficiency', 'Safety', 'Environmental']
        
        for i in range(SCALE_FACTORS['innovation_projects']):
            project_code = f'INNOV{datetime.datetime.now().year}{i+1:05d}'
            start_date = fake.date_between(start_date='-2y', end_date='now')
            
            innovation_data.append((
                project_code,
                f'Innovation Project: {fake.catch_phrase()}',
                random.choice(project_types),
                random.choice(categories),
                random.randint(1, 200),
                f'{fake.name()}, {fake.name()}, {fake.name()}',
                start_date,
                start_date + datetime.timedelta(days=random.randint(90, 365)),
                start_date + datetime.timedelta(days=random.randint(365, 500)) if random.random() > 0.3 else None,
                random.choice(['Planning', 'In Progress', 'Completed', 'On Hold']),
                round(random.uniform(10000, 500000), 2),
                round(random.uniform(5000, 450000), 2),
                fake.text(max_nb_chars=200),
                fake.text(max_nb_chars=200),
                round(random.uniform(10, 300), 2),
                fake.text(max_nb_chars=150),
                'Patent application filed' if random.random() > 0.8 else None
            ))
        
        cursor.executemany("""
            INSERT INTO innovation_projects (
                project_code, project_name, project_type, innovation_category,
                project_leader, team_members, start_date, target_completion,
                actual_completion, project_status, budget_allocated,
                budget_spent, expected_benefits, actual_benefits,
                roi_percentage, lessons_learned, intellectual_property
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, innovation_data)

    def _populate_maintenance_orders(self, cursor):
        """Populate maintenance orders and tasks"""
        print("  📊 Populating maintenance orders...")
        
        # Get equipment IDs
        cursor.execute("SELECT machine_id FROM production_machines LIMIT 2000")
        equipment_ids = [row[0] for row in cursor.fetchall()]
        
        maintenance_headers = []
        maintenance_tasks = []
        
        for i in range(SCALE_FACTORS['maintenance_orders']):
            maintenance_number = f'MO{datetime.datetime.now().year}{i+1:08d}'
            equipment_id = random.choice(equipment_ids) if equipment_ids else None
            
            maintenance_headers.append((
                maintenance_number,
                random.choice(['Preventive', 'Corrective', 'Predictive', 'Emergency']),
                equipment_id,
                f'MACH{random.randint(1, 15000):06d}',
                random.choice(['High', 'Medium', 'Low']),
                fake.date_time_between(start_date='-30d', end_date='+30d'),
                fake.date_time_between(start_date='-30d', end_date='+30d'),
                fake.date_time_between(start_date='-30d', end_date='+60d'),
                fake.date_time_between(start_date='-30d', end_date='+60d'),
                random.choice(['Scheduled', 'In Progress', 'Completed', 'Cancelled']),
                random.randint(1, 100),
                random.randint(1, 50),
                random.randint(1, 20),
                fake.text(max_nb_chars=200),
                'Follow safety procedures',
                round(random.uniform(2, 16), 2),
                round(random.uniform(1, 20), 2),
                round(random.uniform(500, 5000), 2),
                round(random.uniform(400, 6000), 2)
            ))
            
            # Create 2-5 tasks per maintenance order
            num_tasks = random.randint(2, 5)
            for task_num in range(num_tasks):
                maintenance_tasks.append((
                    i + 1,  # maintenance_id
                    task_num + 1,
                    f'Task {task_num + 1}: {fake.word()}',
                    random.choice(['Inspection', 'Lubrication', 'Replacement', 'Calibration']),
                    round(random.uniform(0.5, 4), 2),
                    round(random.uniform(0.4, 5), 2),
                    random.randint(1, 50),
                    'Standard tools required',
                    'Basic hand tools',
                    random.choice(['Pending', 'In Progress', 'Completed']),
                    fake.date_time_between(start_date='-10d', end_date='now') if random.random() > 0.3 else None,
                    random.choice([True, False]),
                    random.randint(1, 20) if random.random() > 0.5 else None,
                    fake.text(max_nb_chars=100)
                ))
        
        # Insert headers
        cursor.executemany("""
            INSERT INTO maintenance_order_header (
                maintenance_order_number, maintenance_type, equipment_id, equipment_number,
                priority, scheduled_start, actual_start, scheduled_end, actual_end,
                maintenance_status, requested_by, assigned_to, supervisor_id,
                work_description, safety_requirements, estimated_hours, actual_hours,
                estimated_cost, actual_cost
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, maintenance_headers)
        
        # Insert tasks
        batch_size = 5000
        for i in range(0, len(maintenance_tasks), batch_size):
            batch = maintenance_tasks[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO maintenance_tasks (
                    maintenance_id, task_sequence, task_description, task_type,
                    estimated_duration, actual_duration, technician_id, parts_required,
                    tools_required, task_status, completion_date, verification_required,
                    verified_by, comments
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_production_performance(self, cursor):
        """Populate production performance"""
        print("  📊 Populating production performance...")
        
        cursor.execute("SELECT line_id FROM production_lines")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        performance_data = []
        
        for i in range(SCALE_FACTORS['production_performance']):
            planned_qty = round(random.uniform(100, 5000), 4)
            actual_qty = round(planned_qty * random.uniform(0.85, 1.05), 4)
            good_qty = round(actual_qty * random.uniform(0.92, 0.99), 4)
            scrap_qty = round(actual_qty * random.uniform(0.01, 0.05), 4)
            rework_qty = actual_qty - good_qty - scrap_qty
            
            planned_runtime = round(random.uniform(8, 24), 2)
            actual_runtime = round(planned_runtime * random.uniform(0.80, 1.0), 2)
            downtime = planned_runtime - actual_runtime
            
            availability = round((actual_runtime / planned_runtime) * 100, 2)
            performance_rate = round((actual_qty / planned_qty) * 100, 2)
            quality_rate = round((good_qty / actual_qty) * 100, 2) if actual_qty > 0 else 100
            oee = round((availability * performance_rate * quality_rate) / 10000, 2)
            
            performance_data.append((
                random.choice(line_ids) if line_ids else None,
                random.randint(1, 50000),
                fake.date_between(start_date='-90d', end_date='now'),
                random.choice(['Day', 'Night', 'Swing']),
                planned_qty,
                actual_qty,
                good_qty,
                scrap_qty,
                rework_qty,
                planned_runtime,
                actual_runtime,
                downtime,
                availability,
                performance_rate,
                quality_rate,
                oee,
                'Equipment breakdown, Material shortage',
                random.randint(5, 25)
            ))
        
        # Insert in batches
        batch_size = 5000
        for i in range(0, len(performance_data), batch_size):
            batch = performance_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO production_performance (
                    production_line_id, work_order_id, shift_date, shift,
                    planned_quantity, actual_quantity, good_quantity, scrap_quantity,
                    rework_quantity, planned_runtime, actual_runtime, downtime,
                    availability, performance_rate, quality_rate, oee,
                    downtime_reasons, operator_count
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_batch_records(self, cursor):
        """Populate batch records"""
        print("  📊 Populating batch records...")
        
        cursor.execute("SELECT line_id FROM production_lines LIMIT 200")
        line_ids = [row[0] for row in cursor.fetchall()]
        
        batch_headers = []
        batch_details = []
        
        for i in range(SCALE_FACTORS['batch_records']):
            batch_number = f'BATCH{datetime.datetime.now().year}{i+1:08d}'
            
            batch_headers.append((
                batch_number,
                random.randint(1, 1000),
                random.randint(1, 500),
                round(random.uniform(100, 10000), 4),
                random.choice(['KG', 'L', 'EA']),
                random.choice(line_ids) if line_ids else None,
                fake.date_time_between(start_date='-30d', end_date='+30d'),
                fake.date_time_between(start_date='-30d', end_date='+30d'),
                fake.date_time_between(start_date='-30d', end_date='+60d'),
                fake.date_time_between(start_date='-30d', end_date='+60d'),
                random.choice(['Planned', 'In Progress', 'Completed', 'Released']),
                random.choice(['Pass', 'Fail', 'Pending']),
                fake.date_between(start_date='+30d', end_date='+365d'),
                random.randint(1, 200),
                random.randint(1, 50)
            ))
            
            # Create 3-8 details per batch
            num_details = random.randint(3, 8)
            for step_num in range(num_details):
                batch_details.append((
                    i + 1,  # batch_id
                    step_num + 1,
                    f'Step {step_num + 1}: {fake.word()}',
                    random.randint(1, 1000),
                    round(random.uniform(10, 1000), 4),
                    round(random.uniform(9, 1100), 4),
                    random.choice(['KG', 'L', 'EA']),
                    f'LOT{random.randint(100000, 999999)}',
                    fake.date_time_between(start_date='-30d', end_date='now'),
                    round(random.uniform(20, 80), 2),
                    round(random.uniform(0, 10), 2),
                    round(random.uniform(5, 120), 2),
                    random.randint(1, 100),
                    random.randint(1, 50),
                    fake.text(max_nb_chars=100)
                ))
        
        # Insert headers
        cursor.executemany("""
            INSERT INTO batch_record_header (
                batch_number, product_id, recipe_id, batch_size, unit_of_measure,
                production_line_id, planned_start, actual_start, planned_end,
                actual_end, batch_status, quality_status, expiry_date,
                operator_id, supervisor_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, batch_headers)
        
        # Insert details
        batch_size = 10000
        for i in range(0, len(batch_details), batch_size):
            batch = batch_details[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO batch_record_details (
                    batch_id, step_number, step_description, material_id,
                    planned_quantity, actual_quantity, unit_of_measure, lot_number,
                    addition_time, temperature, pressure, mixing_time,
                    operator_id, verified_by, comments
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_process_parameters(self, cursor):
        """Populate process parameters"""
        print("  📊 Populating process parameters...")
        
        cursor.execute("SELECT machine_id FROM production_machines LIMIT 2000")
        equipment_ids = [row[0] for row in cursor.fetchall()]
        
        parameters_data = []
        parameter_types = ['Temperature', 'Pressure', 'Flow Rate', 'Speed', 'Force', 'pH', 'Conductivity']
        
        for i in range(SCALE_FACTORS['process_parameters']):
            param_type = random.choice(parameter_types)
            setpoint = round(random.uniform(20, 200), 6)
            
            parameters_data.append((
                random.choice(equipment_ids) if equipment_ids else None,
                f'{param_type} Control {i+1}',
                param_type,
                setpoint,
                round(setpoint * 0.9, 6),
                round(setpoint * 1.1, 6),
                self._get_parameter_unit(param_type),
                random.choice(['PID', 'On/Off', 'Cascade']),
                True,
                round(setpoint * 0.95, 6),
                round(setpoint * 1.05, 6),
                random.choice([True, False]),
                round(setpoint * 0.85, 6),
                fake.date_between(start_date='-1y', end_date='now')
            ))
        
        cursor.executemany("""
            INSERT INTO process_parameters (
                equipment_id, parameter_name, parameter_type, setpoint_value,
                min_value, max_value, unit_of_measure, control_type,
                alarm_enabled, alarm_low, alarm_high, interlock_enabled,
                interlock_value, last_calibration
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, parameters_data)

    def _populate_recipes(self, cursor):
        """Populate recipe management and steps"""
        print("  📊 Populating recipes...")
        
        recipe_headers = []
        recipe_steps = []
        
        for i in range(SCALE_FACTORS['recipe_management']):
            recipe_code = f'RCP{i+1:06d}'
            
            recipe_headers.append((
                recipe_code,
                f'Recipe {fake.catch_phrase()}',
                random.randint(1, 1000),
                f'V{random.randint(1, 9)}.{random.randint(0, 9)}',
                random.choice(['Active', 'Draft', 'Obsolete']),
                fake.date_between(start_date='-2y', end_date='now'),
                fake.date_between(start_date='+1y', end_date='+3y'),
                random.randint(1, 100),
                random.randint(1, 50),
                fake.date_between(start_date='-30d', end_date='now'),
                random.choice(['Production', 'Development', 'Trial']),
                round(random.uniform(100, 10000), 4),
                round(random.uniform(200, 15000), 4),
                round(random.uniform(85, 98), 2),
                round(random.uniform(2, 24), 2),
                'Mixers, reactors, pumps'
            ))
            
            # Create 5-12 steps per recipe
            num_steps = random.randint(5, 12)
            for step_num in range(num_steps):
                recipe_steps.append((
                    i + 1,  # recipe_id
                    step_num + 1,
                    f'Step {step_num + 1}: {fake.word()}',
                    random.choice(['Mixing', 'Heating', 'Cooling', 'Addition', 'Reaction']),
                    random.randint(1, 2000),
                    round(random.uniform(10, 240), 2),
                    round(random.uniform(20, 200), 2),
                    round(random.uniform(0, 50), 2),
                    round(random.uniform(100, 3000), 2),
                    'Material additions as per formula',
                    'Temperature, pressure monitoring',
                    'Visual inspection required',
                    'PPE required, ventilation check'
                ))
        
        # Insert headers
        cursor.executemany("""
            INSERT INTO recipe_management (
                recipe_code, recipe_name, product_id, version, status,
                effective_date, expiry_date, created_by, approved_by,
                approval_date, recipe_type, batch_size_min, batch_size_max,
                yield_percentage, process_time_hours, equipment_required
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, recipe_headers)
        
        # Insert steps
        batch_size = 10000
        for i in range(0, len(recipe_steps), batch_size):
            batch = recipe_steps[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO recipe_steps (
                    recipe_id, step_number, step_name, step_type, equipment_id,
                    duration_minutes, temperature_setpoint, pressure_setpoint,
                    speed_setpoint, material_additions, critical_parameters,
                    quality_checks, safety_requirements
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_energy_consumption(self, cursor):
        """Populate energy consumption"""
        print("  📊 Populating energy consumption...")
        
        cursor.execute("SELECT machine_id FROM production_machines LIMIT 1000")
        equipment_ids = [row[0] for row in cursor.fetchall()]
        
        consumption_data = []
        
        for i in range(SCALE_FACTORS['energy_consumption']):
            electricity = round(random.uniform(100, 5000), 4)
            gas = round(random.uniform(10, 500), 4)
            production_output = round(random.uniform(100, 10000), 4)
            
            consumption_data.append((
                random.choice(equipment_ids) if equipment_ids else None,
                fake.date_between(start_date='-1y', end_date='now'),
                random.randint(0, 23),
                electricity,
                gas,
                round(random.uniform(50, 1000), 4),
                round(random.uniform(100, 2000), 4),
                round(random.uniform(10, 200), 4),
                production_output,
                round(electricity / production_output, 6) if production_output > 0 else 0,
                round(random.uniform(0.8, 1.0), 3),
                round(electricity * 1.2, 2),
                round(electricity * 0.12, 2),
                round(gas * 0.8, 2),
                round(electricity * 0.12 + gas * 0.8, 2)
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(consumption_data), batch_size):
            batch = consumption_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO energy_consumption (
                    equipment_id, measurement_date, measurement_hour, electricity_kwh,
                    natural_gas_m3, compressed_air_m3, steam_kg, water_m3,
                    production_output, specific_energy_consumption, power_factor,
                    peak_demand_kw, cost_electricity, cost_gas, cost_total
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_material_consumption(self, cursor):
        """Populate material consumption"""
        print("  📊 Populating material consumption...")
        
        consumption_data = []
        
        for i in range(SCALE_FACTORS['material_consumption']):
            planned_qty = round(random.uniform(10, 1000), 4)
            actual_qty = round(planned_qty * random.uniform(0.95, 1.05), 4)
            cost_per_unit = round(random.uniform(1, 100), 4)
            
            consumption_data.append((
                random.randint(1, 50000),
                random.randint(1, 1000),
                f'BATCH{random.randint(100000, 999999)}',
                planned_qty,
                actual_qty,
                random.choice(['KG', 'L', 'EA', 'M']),
                fake.date_time_between(start_date='-30d', end_date='now'),
                random.randint(1, 200),
                f'LOC-{random.randint(1, 1000)}',
                cost_per_unit,
                round(actual_qty * cost_per_unit, 2),
                round(actual_qty - planned_qty, 4),
                round(((actual_qty - planned_qty) / planned_qty * 100) if planned_qty > 0 else 0, 2),
                random.choice(['Normal', 'Shortage', 'Excess', 'Waste'])
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(consumption_data), batch_size):
            batch = consumption_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO material_consumption (
                    work_order_id, material_id, batch_number, planned_quantity,
                    actual_quantity, unit_of_measure, consumption_date, operator_id,
                    from_location, cost_per_unit, total_cost, variance_quantity,
                    variance_percentage, reason_code
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _populate_quality_events(self, cursor):
        """Populate quality events"""
        print("  📊 Populating quality events...")
        
        events_data = []
        event_types = ['Defect', 'Non-Conformance', 'Customer Complaint', 'Audit Finding', 'Process Deviation']
        
        for i in range(SCALE_FACTORS['quality_events']):
            event_number = f'QE{datetime.datetime.now().year}{i+1:06d}'
            
            events_data.append((
                event_number,
                random.choice(event_types),
                random.choice(['Critical', 'Major', 'Minor']),
                random.randint(1, 50000),
                f'BATCH{random.randint(100000, 999999)}',
                random.randint(1, 1000),
                random.randint(1, 2000),
                fake.date_time_between(start_date='-90d', end_date='now'),
                random.randint(1, 100),
                fake.text(max_nb_chars=200),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                fake.text(max_nb_chars=150),
                round(random.uniform(10, 10000), 4),
                round(random.uniform(1000, 50000), 2),
                random.choice(['Open', 'In Progress', 'Closed']),
                fake.date_time_between(start_date='-30d', end_date='now') if random.random() > 0.3 else None
            ))
        
        cursor.executemany("""
            INSERT INTO quality_events (
                event_number, event_type, severity, work_order_id, batch_number,
                product_id, equipment_id, event_date, detected_by, description,
                root_cause, immediate_action, corrective_action, preventive_action,
                quantity_affected, cost_impact, event_status, closed_date
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, events_data)

    def _get_parameter_unit(self, param_type):
        """Get unit for parameter type"""
        units = {
            'Temperature': '°C',
            'Pressure': 'bar',
            'Flow Rate': 'L/min',
            'Speed': 'RPM',
            'Force': 'N',
            'pH': 'pH',
            'Conductivity': 'µS/cm'
        }
        return units.get(param_type, 'units')

    def _populate_inventory_transactions(self, cursor):
        """Populate inventory transactions"""
        print("  📊 Populating inventory transactions...")
        
        transactions_data = []
        transaction_types = ['Receipt', 'Issue', 'Transfer', 'Adjustment', 'Return']
        
        for i in range(SCALE_FACTORS['inventory_transactions']):
            transaction_number = f'IT{datetime.datetime.now().year}{i+1:08d}'
            quantity = round(random.uniform(1, 1000), 4)
            unit_cost = round(random.uniform(1, 500), 4)
            
            transactions_data.append((
                transaction_number,
                random.choice(transaction_types),
                random.randint(1, 1000),
                f'LOC-{random.randint(1, 1000)}',
                f'LOC-{random.randint(1, 1000)}',
                quantity,
                random.choice(['KG', 'L', 'EA', 'BOX']),
                f'BATCH{random.randint(100000, 999999)}',
                fake.date_time_between(start_date='-90d', end_date='now'),
                f'DOC{random.randint(100000, 999999)}',
                random.choice(['PO', 'WO', 'SO', 'TR']),
                random.randint(1, 200),
                random.randint(1, 50),
                f'CC{random.randint(1000, 9999)}',
                unit_cost,
                round(quantity * unit_cost, 2)
            ))
        
        # Insert in batches
        batch_size = 10000
        for i in range(0, len(transactions_data), batch_size):
            batch = transactions_data[i:i+batch_size]
            cursor.executemany("""
                INSERT INTO inventory_transactions (
                    transaction_number, transaction_type, material_id, location_from,
                    location_to, quantity, unit_of_measure, batch_number,
                    transaction_date, reference_document, reference_type,
                    performed_by, verified_by, cost_center, unit_cost, total_value
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch)

    def _get_sensor_unit(self, sensor_type):
        """Get appropriate unit for sensor type"""
        units = {
            'Temperature': '°C',
            'Pressure': 'bar',
            'Flow': 'L/min',
            'Level': '%',
            'Vibration': 'mm/s',
            'pH': 'pH',
            'Humidity': '%RH'
        }
        return units.get(sensor_type, 'units')
    
    def _get_material_compatibility(self, sensor_type):
        """Get material compatibility for sensor type"""
        compatibility = {
            'Temperature': 'All common materials',
            'Pressure': 'Stainless steel, Hastelloy',
            'Flow': 'PVC, Stainless steel',
            'Level': 'PTFE, Ceramic',
            'Vibration': 'All materials',
            'pH': 'Glass, PTFE',
            'Humidity': 'Polymer materials'
        }
        return compatibility.get(sensor_type, 'Standard materials')
    
    def close(self):
        """Close MySQL connection"""
        if self.conn:
            self.conn.close()
            print("🔒 MySQL connection closed")    

class MongoDBCompleteOntology:
    """MongoDB: ALL IoT & Environmental Ontologies (50+ collections)"""
    
    def __init__(self):
        self.client = None
        self.db = None
        
    def connect(self):
        """Connect to MongoDB"""
        try:
            self.client = pymongo.MongoClient(
                host=MONGODB_CONFIG['host'],
                port=MONGODB_CONFIG['port'],
                serverSelectionTimeoutMS=5000
            )
            # Test connection
            self.client.admin.command('ping')
            
            # Drop existing database and create new one
            self.client.drop_database(MONGODB_CONFIG['database'])
            self.db = self.client[MONGODB_CONFIG['database']]
            print(f"✅ Connected to MongoDB: {MONGODB_CONFIG['database']}")
            
        except Exception as e:
            print(f"❌ MongoDB connection error: {e}")
            raise
            
    def create_collections_and_indexes(self):
        """Create all collections with appropriate indexes"""
        print("\n🏗️  Creating MongoDB collections and indexes...")
        
        # IoT Device Collections
        collections_with_indexes = {
            # Time-series Collections
            'sensor_readings': [
                [('sensor_id', 1), ('timestamp', -1)],
                [('timestamp', -1)],
                [('alarm_status', 1)]
            ],
            'device_diagnostics': [
                [('device_id', 1), ('timestamp', -1)],
                [('timestamp', -1)],
                [('health_status', 1)]
            ],
            'equipment_telemetry': [
                [('equipment_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            'process_data_streams': [
                [('process_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            'alarm_events': [
                [('equipment_id', 1), ('timestamp', -1)],
                [('alarm_priority', 1), ('timestamp', -1)]
            ],
            
            # Environmental Time-series Collections
            'weather_conditions': [
                [('weather_station_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            'air_quality_readings': [
                [('station_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            'hvac_performance_data': [
                [('hvac_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            'energy_consumption_data': [
                [('meter_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            'water_usage_data': [
                [('meter_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            'building_automation_data': [
                [('building_id', 1), ('system_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            'environmental_monitoring': [
                [('monitoring_point_id', 1), ('timestamp', -1)],
                [('timestamp', -1)]
            ],
            
            # Master Data Collections
            'geographic_master': [
                [('location_id', 1)],
                [('coordinates', '2dsphere')]
            ],
            'climate_zone_master': [
                [('climate_zone_id', 1)]
            ],
            'hvac_systems_master': [
                [('hvac_id', 1)]
            ],
            'air_quality_stations_master': [
                [('station_id', 1)],
                [('location', '2dsphere')]
            ],
            'building_systems_master': [
                [('building_id', 1)]
            ],
            'utility_systems_master': [
                [('utility_id', 1)]
            ],
            'energy_meters_master': [
                [('meter_id', 1)]
            ],
            'water_systems_master': [
                [('system_id', 1)]
            ],
            
            # Event Collections
            'environmental_events': [
                [('event_date', -1)],
                [('location_id', 1), ('event_date', -1)],
                [('severity_level', 1)]
            ],
            'system_events': [
                [('system_id', 1), ('event_timestamp', -1)],
                [('event_timestamp', -1)]
            ],
            'maintenance_events': [
                [('equipment_id', 1), ('event_timestamp', -1)],
                [('event_timestamp', -1)]
            ],
            
            # Analytics Collections
            'seasonal_patterns': [
                [('location_id', 1), ('season_name', 1)]
            ],
            'climate_impact_factors': [
                [('factor_id', 1)]
            ],
            'energy_efficiency_metrics': [
                [('system_id', 1), ('measurement_date', -1)]
            ],
            'environmental_compliance_data': [
                [('compliance_date', -1)],
                [('facility_id', 1)]
            ]
        }
        
        # Create collections and indexes
        for collection_name, indexes in collections_with_indexes.items():
            collection = self.db[collection_name]
            
            # Create indexes
            for index_spec in indexes:
                try:
                    collection.create_index(index_spec)
                except Exception as e:
                    print(f"⚠️  Warning: Could not create index for {collection_name}: {e}")
                    
        # Set up TTL indexes for time-series data (auto-delete old data)
        ttl_collections = {
            'sensor_readings': 90,  # Keep 90 days
            'device_diagnostics': 60,  # Keep 60 days
            'weather_conditions': 365,  # Keep 1 year
            'air_quality_readings': 365,
            'energy_consumption_data': 730,  # Keep 2 years
            'alarm_events': 30  # Keep 30 days
        }
        
        for collection_name, days in ttl_collections.items():
            self.db[collection_name].create_index(
                'timestamp', 
                expireAfterSeconds=days * 24 * 60 * 60
            )
            
        print("✅ Created all MongoDB collections with indexes")
        
    def populate_all_data(self):
        """Populate all MongoDB collections with IoT and environmental data"""
        print("\n📊 Starting MongoDB IoT and Environmental data population...")
        
        # PHASE 1: Master Data (Reference Collections)
        self._populate_geographic_master()
        self._populate_climate_zones()
        self._populate_hvac_systems_master()
        self._populate_air_quality_stations_master()
        self._populate_building_systems_master()
        self._populate_utility_systems_master()
        self._populate_energy_meters_master()
        self._populate_water_systems_master()
        
        # PHASE 2: Environmental Master Data
        self._populate_seasonal_patterns()
        self._populate_climate_impact_factors()
        
        # PHASE 3: Time-series IoT Data (Large Volume)
        self._populate_sensor_readings()
        self._populate_device_diagnostics()
        self._populate_equipment_telemetry()
        self._populate_process_data_streams()
        
        # PHASE 4: Environmental Time-series Data
        self._populate_weather_conditions()
        self._populate_air_quality_readings()
        self._populate_hvac_performance_data()
        self._populate_energy_consumption_data()
        self._populate_water_usage_data()
        self._populate_building_automation_data()
        self._populate_environmental_monitoring()
        
        # PHASE 5: Event Data
        self._populate_environmental_events()
        self._populate_system_events()
        self._populate_alarm_events()
        self._populate_maintenance_events()
        
        # PHASE 6: Analytics and Compliance Data
        self._populate_energy_efficiency_metrics()
        self._populate_environmental_compliance_data()
        
        print("✅ Completed all MongoDB data population successfully")
        
    def _populate_geographic_master(self):
        """Populate geographic master data"""
        print("  📊 Populating geographic master data...")
        
        geographic_data = []
        
        for i in range(IOT_SCALE_FACTORS['geographic_locations']):
            lat = round(random.uniform(-90, 90), 6)
            lon = round(random.uniform(-180, 180), 6)
            
            doc = {
                'location_id': f'GEO_{i+1:06d}',
                'location_name': fake.city(),
                'country': fake.country(),
                'region': fake.state(),
                'coordinates': {
                    'type': 'Point',
                    'coordinates': [lon, lat]
                },
                'latitude': lat,
                'longitude': lon,
                'elevation': round(random.uniform(-100, 8000), 2),
                'time_zone': random.choice(['UTC-8', 'UTC-5', 'UTC+0', 'UTC+1', 'UTC+8']),
                'climate_zone': random.choice(['Tropical', 'Temperate', 'Arctic', 'Desert', 'Mediterranean']),
                'population': random.randint(1000, 10000000),
                'economic_activity': random.choice(['Industrial', 'Agricultural', 'Service', 'Mixed']),
                'infrastructure_rating': random.choice(['Excellent', 'Good', 'Fair', 'Poor']),
                'transportation_access': random.choice(['Highway', 'Rail', 'Port', 'Airport']),
                'utilities_availability': random.choice(['Full', 'Partial', 'Limited']),
                'environmental_risk_level': random.choice(['Low', 'Medium', 'High']),
                'natural_disaster_history': random.choice(['None', 'Floods', 'Earthquakes', 'Hurricanes']),
                'regulatory_environment': random.choice(['Favorable', 'Neutral', 'Restrictive']),
                'labor_availability': random.choice(['Abundant', 'Adequate', 'Scarce']),
                'cost_of_operations': random.choice(['Low', 'Medium', 'High']),
                'market_accessibility': random.choice(['Excellent', 'Good', 'Limited']),
                'competitive_landscape': random.choice(['Low', 'Medium', 'High']),
                'growth_potential': random.choice(['High', 'Medium', 'Low']),
                'strategic_importance': random.choice(['Critical', 'Important', 'Standard']),
                'created_date': datetime.datetime.now(datetime.timezone.utc),
                'last_updated': datetime.datetime.now(datetime.timezone.utc)
            }
            geographic_data.append(doc)
            
            # Insert in batches
            if len(geographic_data) >= 1000:
                self.db.geographic_master.insert_many(geographic_data)
                geographic_data = []
                
        if geographic_data:
            self.db.geographic_master.insert_many(geographic_data)
            
    def _populate_climate_zones(self):
        """Populate climate zones master data"""
        print("  📊 Populating climate zones...")
        
        climate_data = []
        zone_types = ['Tropical', 'Temperate', 'Arctic', 'Desert', 'Mediterranean', 'Continental']
        
        for i in range(IOT_SCALE_FACTORS['climate_zones']):
            zone_type = random.choice(zone_types)
            
            doc = {
                'climate_zone_id': f'CZ_{i+1:03d}',
                'zone_name': f"{zone_type} Zone {i+1}",
                'classification_system': random.choice(['Köppen', 'Thornthwaite', 'Trewartha']),
                'zone_type': zone_type,
                'temperature_range': {
                    'min': random.randint(-20, 10),
                    'max': random.randint(25, 45),
                    'unit': 'Celsius'
                },
                'precipitation_range': {
                    'min': random.randint(0, 500),
                    'max': random.randint(1000, 3000),
                    'unit': 'mm'
                },
                'humidity_range': {
                    'min': random.randint(20, 40),
                    'max': random.randint(60, 90),
                    'unit': 'percent'
                },
                'seasonal_variation': random.choice(['High', 'Medium', 'Low']),
                'dominant_weather_patterns': random.choice(['Monsoon', 'Trade Winds', 'Westerlies', 'Polar']),
                'vegetation_type': random.choice(['Rainforest', 'Grassland', 'Desert', 'Tundra', 'Forest']),
                'agricultural_suitability': random.choice(['Excellent', 'Good', 'Fair', 'Poor']),
                'industrial_considerations': random.choice(['Favorable', 'Moderate', 'Challenging']),
                'energy_requirements': random.choice(['High Cooling', 'High Heating', 'Moderate', 'Low']),
                'infrastructure_challenges': random.choice(['Minimal', 'Moderate', 'Significant']),
                'natural_disaster_risks': random.choice(['Low', 'Medium', 'High']),
                'environmental_regulations': random.choice(['Strict', 'Moderate', 'Relaxed']),
                'climate_change_impact': random.choice(['High Risk', 'Medium Risk', 'Low Risk']),
                'adaptation_requirements': random.choice(['Critical', 'Important', 'Optional']),
                'monitoring_stations': random.randint(5, 50),
                'data_quality_rating': random.choice(['Excellent', 'Good', 'Fair']),
                'research_activity_level': random.choice(['High', 'Medium', 'Low']),
                'created_date': datetime.datetime.now(datetime.timezone.utc)
            }
            climate_data.append(doc)
            
        self.db.climate_zone_master.insert_many(climate_data)
        
    def _populate_hvac_systems_master(self):
        """Populate HVAC systems master data"""
        print("  📊 Populating HVAC systems master...")
        
        hvac_data = []
        
        for i in range(IOT_SCALE_FACTORS['hvac_systems']):
            doc = {
                'hvac_id': f'HVAC_{i+1:04d}',
                'system_name': f"HVAC System {i+1:04d}",
                'system_type': random.choice(['Central Air', 'Heat Pump', 'Chiller', 'Boiler', 'Hybrid']),
                'capacity_rating': round(random.uniform(50, 2000), 2),
                'capacity_unit': 'tons',
                'energy_efficiency_rating': round(random.uniform(12, 25), 2),
                'fuel_type': random.choice(['Electric', 'Gas', 'Oil', 'Steam', 'Geothermal']),
                'installation_date': fake.date_time_between(start_date='-15y', end_date='now'),
                'manufacturer': random.choice(['Trane', 'Carrier', 'Lennox', 'York', 'Daikin']),
                'model_number': f"Model-{random.randint(1000, 9999)}",
                'serial_number': fake.uuid4()[:16],
                'control_system': random.choice(['Manual', 'Programmable', 'Smart', 'Building Automation']),
                'zone_control': random.choice([True, False]),
                'air_filtration_level': random.choice(['Basic', 'MERV 8', 'MERV 13', 'HEPA']),
                'humidity_control': random.choice([True, False]),
                'ventilation_rate': round(random.uniform(0.1, 2.0), 2),
                'ventilation_unit': 'CFM per sq ft',
                'maintenance_schedule': random.choice(['Monthly', 'Quarterly', 'Semi-Annual', 'Annual']),
                'service_provider': fake.company(),
                'warranty_expiry': fake.date_time_between(start_date='now', end_date='+5y'),
                'operating_hours_annual': random.randint(2000, 8760),
                'energy_consumption_annual': round(random.uniform(10000, 100000), 2),
                'maintenance_cost_annual': round(random.uniform(1000, 10000), 2),
                'operational_status': random.choice(['Running', 'Standby', 'Maintenance', 'Fault']),
                'location_id': f'GEO_{random.randint(1, IOT_SCALE_FACTORS["geographic_locations"]):06d}',
                'building_id': f'BLD_{random.randint(1, 1000):04d}',
                'created_date': datetime.datetime.now(datetime.timezone.utc)
            }
            hvac_data.append(doc)
            
            if len(hvac_data) >= 500:
                self.db.hvac_systems_master.insert_many(hvac_data)
                hvac_data = []
                
        if hvac_data:
            self.db.hvac_systems_master.insert_many(hvac_data)
            
    def _populate_sensor_readings(self):
        """Populate sensor readings time-series data (largest collection)"""
        print("  📊 Populating sensor readings (time-series)...")
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        # Process in daily batches to manage memory
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            daily_readings = []
            
            print(f"    • Processing day {day+1}/{IOT_SCALE_FACTORS['data_collection_days']}")
            
            # Generate readings for each minute of the day
            for minute in range(IOT_SCALE_FACTORS['sensor_readings_per_day']):
                timestamp = current_date + datetime.timedelta(minutes=minute)
                
                # Generate readings for a subset of sensors each minute (to manage volume)
                sensors_per_minute = min(1000, IOT_SCALE_FACTORS['sensors_count'])
                
                for sensor_num in range(sensors_per_minute):
                    sensor_id = f'SENS_{sensor_num+1:08d}'
                    
                    # Generate realistic sensor reading based on type
                    sensor_type = self._get_sensor_type(sensor_num)
                    reading_value, unit = self._generate_sensor_reading(sensor_type, timestamp)
                    
                    doc = {
                        'sensor_id': sensor_id,
                        'timestamp': timestamp,
                        'reading_value': reading_value,
                        'reading_unit': unit,
                        'sensor_type': sensor_type,
                        'data_quality': random.choice(['Good', 'Poor', 'Uncertain', 'Bad']),
                        'alarm_status': random.choice(['Normal', 'Warning', 'Alarm', 'Critical']),
                        'calibration_factor': round(random.uniform(0.95, 1.05), 4),
                        'raw_value': round(reading_value * random.uniform(0.98, 1.02), 6),
                        'equipment_id': f'MACH_{random.randint(1, 15000):06d}',
                        'location_id': f'GEO_{random.randint(1, 1000):06d}',
                        'processing_status': 'Processed',
                        'data_source': 'IoT Gateway',
                        'created_timestamp': datetime.datetime.now(datetime.timezone.utc)
                    }
                    daily_readings.append(doc)
                    
                    # Insert in smaller batches within the day
                    if len(daily_readings) >= 10000:
                        self.db.sensor_readings.insert_many(daily_readings)
                        daily_readings = []
                        
            # Insert remaining readings for the day
            if daily_readings:
                self.db.sensor_readings.insert_many(daily_readings)
                
        print(f"    • Completed sensor readings: ~{IOT_SCALE_FACTORS['data_collection_days'] * IOT_SCALE_FACTORS['sensor_readings_per_day'] * 1000:,} documents")
        
    def _populate_device_diagnostics(self):
        """Populate device diagnostics data"""
        print("  📊 Populating device diagnostics...")
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            diagnostics_data = []
            
            # Every 5 minutes
            for reading in range(IOT_SCALE_FACTORS['device_diagnostics_per_day']):
                timestamp = current_date + datetime.timedelta(minutes=reading * 5)
                
                # Generate diagnostics for subset of devices
                devices_per_reading = min(500, IOT_SCALE_FACTORS['devices_count'])
                
                for device_num in range(devices_per_reading):
                    device_id = f'DEV_{device_num+1:08d}'
                    
                    health_status = random.choice(['Healthy', 'Warning', 'Fault', 'Critical'])
                    
                    doc = {
                        'device_id': device_id,
                        'timestamp': timestamp,
                        'health_status': health_status,
                        'diagnostic_code': f'DIAG_{random.randint(1000, 9999)}',
                        'diagnostic_message': self._generate_diagnostic_message(health_status),
                        'battery_level': round(random.uniform(0, 100), 1),
                        'signal_strength': round(random.uniform(-100, 0), 1),
                        'memory_usage': round(random.uniform(0, 100), 1),
                        'cpu_utilization': round(random.uniform(0, 100), 1),
                        'temperature': round(random.uniform(20, 80), 2),
                        'network_status': random.choice(['Connected', 'Disconnected', 'Poor']),
                        'firmware_version': f'v{random.randint(1, 9)}.{random.randint(0, 9)}.{random.randint(0, 9)}',
                        'last_maintenance': fake.date_time_between(start_date='-90d', end_date='now'),
                        'uptime_hours': round(random.uniform(0, 8760), 2),
                        'error_count': random.randint(0, 100),
                        'communication_protocol': random.choice(['MQTT', 'HTTP', 'CoAP', 'LoRaWAN']),
                        'device_type': random.choice(['Gateway', 'Sensor', 'Actuator', 'Controller']),
                        'location_id': f'GEO_{random.randint(1, 1000):06d}'
                    }
                    diagnostics_data.append(doc)
                    
                    if len(diagnostics_data) >= 5000:
                        self.db.device_diagnostics.insert_many(diagnostics_data)
                        diagnostics_data = []
                        
            if diagnostics_data:
                self.db.device_diagnostics.insert_many(diagnostics_data)
                
    def _populate_weather_conditions(self):
        """Populate weather conditions time-series data"""
        print("  📊 Populating weather conditions...")
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            weather_data = []
            
            for hour in range(24):
                timestamp = current_date + datetime.timedelta(hours=hour)
                
                for station_id in range(IOT_SCALE_FACTORS['weather_stations']):
                    station_id_str = f'WS_{station_id+1:05d}'
                    
                    # Generate correlated weather data
                    base_temp = random.uniform(-20, 45)
                    humidity = max(20, min(95, 100 - abs(base_temp - 20) * 2 + random.uniform(-10, 10)))
                    
                    doc = {
                        'weather_station_id': station_id_str,
                        'timestamp': timestamp,
                        'temperature': round(base_temp, 2),
                        'humidity': round(humidity, 1),
                        'pressure': round(random.uniform(980, 1030), 2),
                        'wind_speed': round(random.uniform(0, 50), 1),
                        'wind_direction': random.randint(0, 359),
                        'precipitation': round(max(0, random.uniform(-5, 50)), 2),
                        'visibility': round(random.uniform(1, 50), 1),
                        'cloud_cover': random.randint(0, 100),
                        'uv_index': max(0, min(11, int(base_temp / 5) + random.randint(-2, 2))),
                        'dew_point': round(base_temp - random.uniform(5, 20), 2),
                        'heat_index': round(base_temp + humidity * 0.1, 2),
                        'wind_chill': round(base_temp - random.uniform(0, 10), 2),
                        'air_quality_index': random.randint(0, 500),
                        'weather_condition': random.choice(['Clear', 'Cloudy', 'Rainy', 'Stormy', 'Foggy']),
                        'season': self._get_season(timestamp),
                        'daylight_hours': round(random.uniform(8, 16), 2),
                        'moon_phase': random.choice(['New', 'Waxing', 'Full', 'Waning']),
                        'solar_radiation': round(max(0, random.uniform(-100, 1000)), 2),
                        'forecast_accuracy': round(random.uniform(0.7, 0.99), 3),
                        'location_id': f'GEO_{random.randint(1, 1000):06d}'
                    }
                    weather_data.append(doc)
                    
                    if len(weather_data) >= 2000:
                        self.db.weather_conditions.insert_many(weather_data)
                        weather_data = []
                        
            if weather_data:
                self.db.weather_conditions.insert_many(weather_data)
                
    def _populate_air_quality_readings(self):
        """Populate air quality readings"""
        print("  📊 Populating air quality readings...")
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            air_quality_data = []
            
            # 4 readings per hour
            for reading in range(24 * IOT_SCALE_FACTORS['air_quality_readings_per_hour']):
                timestamp = current_date + datetime.timedelta(minutes=reading * 15)
                
                for station_id in range(IOT_SCALE_FACTORS['air_quality_stations']):
                    station_id_str = f'AQ_{station_id+1:05d}'
                    
                    doc = {
                        'station_id': station_id_str,
                        'timestamp': timestamp,
                        'aqi': random.randint(0, 500),
                        'pm25': round(random.uniform(0, 250), 2),
                        'pm10': round(random.uniform(0, 350), 2),
                        'ozone': round(random.uniform(0, 0.2), 4),
                        'no2': round(random.uniform(0, 0.1), 4),
                        'so2': round(random.uniform(0, 0.075), 4),
                        'co': round(random.uniform(0, 50), 2),
                        'temperature': round(random.uniform(-10, 40), 2),
                        'humidity': round(random.uniform(20, 90), 1),
                        'wind_speed': round(random.uniform(0, 20), 1),
                        'wind_direction': random.randint(0, 359),
                        'quality_category': random.choice(['Good', 'Moderate', 'Unhealthy', 'Hazardous']),
                        'dominant_pollutant': random.choice(['PM2.5', 'PM10', 'O3', 'NO2', 'SO2']),
                        'health_advisory': random.choice(['None', 'Sensitive Groups', 'General Public', 'Emergency']),
                        'location_id': f'GEO_{random.randint(1, 1000):06d}',
                        'calibration_status': random.choice(['Calibrated', 'Needs Calibration']),
                        'data_validity': random.choice(['Valid', 'Questionable', 'Invalid'])
                    }
                    air_quality_data.append(doc)
                    
                    if len(air_quality_data) >= 5000:
                        self.db.air_quality_readings.insert_many(air_quality_data)
                        air_quality_data = []
                        
            if air_quality_data:
                self.db.air_quality_readings.insert_many(air_quality_data)
                    
    def _get_sensor_type(self, sensor_num):
        """Get sensor type based on sensor number"""
        types = ['Temperature', 'Pressure', 'Flow', 'Level', 'Vibration', 'pH', 'Conductivity', 'Speed']
        return types[sensor_num % len(types)]
        
    def _generate_sensor_reading(self, sensor_type, timestamp):
        """Generate realistic sensor reading based on type and time"""
        # Add some time-based variation
        hour_factor = 1 + 0.1 * math.sin(timestamp.hour * math.pi / 12)
        
        readings = {
            'Temperature': (round(random.uniform(20, 80) * hour_factor, 2), '°C'),
            'Pressure': (round(random.uniform(0, 50) * hour_factor, 2), 'bar'),
            'Flow': (round(random.uniform(0, 1000) * hour_factor, 2), 'L/min'),
            'Level': (round(random.uniform(0, 100), 2), '%'),
            'Vibration': (round(random.uniform(0, 20), 4), 'mm/s'),
            'pH': (round(random.uniform(6, 9), 2), 'pH'),
            'Conductivity': (round(random.uniform(0, 2000), 2), 'µS/cm'),
            'Speed': (round(random.uniform(0, 3600), 2), 'RPM')
        }
        return readings.get(sensor_type, (round(random.uniform(0, 100), 2), 'units'))
        
    def _generate_diagnostic_message(self, health_status):
        """Generate diagnostic message based on health status"""
        messages = {
            'Healthy': ['System operating normally', 'All parameters within range', 'No issues detected'],
            'Warning': ['Temperature slightly elevated', 'Memory usage high', 'Signal strength low'],
            'Fault': ['Communication timeout', 'Sensor malfunction', 'Power supply issue'],
            'Critical': ['System failure detected', 'Emergency shutdown required', 'Immediate attention needed']
        }
        return random.choice(messages.get(health_status, ['Status unknown']))
        
    def _get_season(self, timestamp):
        """Get season based on timestamp"""
        month = timestamp.month
        if month in [12, 1, 2]:
            return 'Winter'
        elif month in [3, 4, 5]:
            return 'Spring'
        elif month in [6, 7, 8]:
            return 'Summer'
        else:
            return 'Fall'

    def _populate_air_quality_stations_master(self):
        """Populate air quality stations master data"""
        print("  📊 Populating air quality stations master...")
        
        # Get existing geographic locations for reference
        geo_locations = list(self.db.geographic_master.find({}, {'location_id': 1, 'coordinates': 1, 'location_name': 1}))
        
        stations_data = []
        
        for i in range(IOT_SCALE_FACTORS['air_quality_stations']):
            # Link to existing geographic location
            geo_location = random.choice(geo_locations) if geo_locations else None
            
            doc = {
                'station_id': f'AQ_{i+1:05d}',
                'station_name': f'Air Quality Station {i+1:05d}',
                'location_id': geo_location['location_id'] if geo_location else f'GEO_{random.randint(1, 1000):06d}',
                'coordinates': geo_location['coordinates'] if geo_location else {
                    'type': 'Point',
                    'coordinates': [round(random.uniform(-180, 180), 6), round(random.uniform(-90, 90), 6)]
                },
                'station_type': random.choice(['Industrial', 'Urban', 'Rural', 'Roadside', 'Background']),
                'monitoring_parameters': random.choice([
                    ['PM2.5', 'PM10', 'O3', 'NO2', 'SO2', 'CO'],
                    ['PM2.5', 'PM10', 'O3', 'NO2'],
                    ['PM2.5', 'PM10', 'O3', 'NO2', 'SO2', 'CO', 'VOCs'],
                    ['PM2.5', 'PM10', 'NO2', 'SO2']
                ]),
                'installation_date': fake.date_time_between(start_date='-10y', end_date='-1y'),
                'operator_organization': random.choice(['EPA', 'State DEQ', 'City Environmental', 'Private Contractor']),
                'measurement_method': random.choice(['Continuous', 'Intermittent', 'Manual']),
                'sampling_frequency': random.choice(['1 minute', '5 minutes', '15 minutes', '1 hour']),
                'calibration_frequency': random.choice(['Daily', 'Weekly', 'Monthly']),
                'data_transmission_method': random.choice(['Cellular', 'WiFi', 'Satellite', 'Landline']),
                'power_source': random.choice(['Grid', 'Solar', 'Battery', 'Hybrid']),
                'maintenance_schedule': random.choice(['Weekly', 'Bi-weekly', 'Monthly']),
                'quality_assurance_level': random.choice(['Level I', 'Level II', 'Level III']),
                'nearby_emission_sources': random.choice([
                    ['Traffic', 'Industrial'],
                    ['Residential', 'Commercial'],
                    ['Industrial', 'Power Plant'],
                    ['Traffic', 'Construction']
                ]),
                'meteorological_sensors': random.choice([True, False]),
                'public_access': random.choice([True, False]),
                'alert_thresholds': {
                    'pm25': random.randint(35, 55),
                    'pm10': random.randint(150, 250),
                    'ozone': round(random.uniform(0.07, 0.12), 3),
                    'no2': round(random.uniform(0.05, 0.1), 3)
                },
                'operational_status': random.choice(['Active', 'Under Maintenance', 'Decommissioned']),
                'created_date': datetime.datetime.now(datetime.timezone.utc)
            }
            stations_data.append(doc)
            
            if len(stations_data) >= 200:
                self.db.air_quality_stations_master.insert_many(stations_data)
                stations_data = []
                
        if stations_data:
            self.db.air_quality_stations_master.insert_many(stations_data)

    def _populate_building_systems_master(self):
        """Populate building systems master data"""
        print("  📊 Populating building systems master...")
        
        # Get existing geographic locations
        geo_locations = list(self.db.geographic_master.find({}, {'location_id': 1, 'location_name': 1}))
        
        buildings_data = []
        
        for i in range(IOT_SCALE_FACTORS['building_systems']):
            geo_location = random.choice(geo_locations) if geo_locations else None
            
            doc = {
                'building_id': f'BLD_{i+1:05d}',
                'building_name': f'Building {i+1:05d} - {fake.company()}',
                'location_id': geo_location['location_id'] if geo_location else f'GEO_{random.randint(1, 1000):06d}',
                'building_type': random.choice(['Manufacturing', 'Office', 'Warehouse', 'Laboratory', 'Mixed Use']),
                'construction_year': random.randint(1980, 2023),
                'total_floor_area': round(random.uniform(5000, 500000), 2),
                'number_of_floors': random.randint(1, 20),
                'occupancy_capacity': random.randint(50, 5000),
                'energy_efficiency_rating': random.choice(['A+', 'A', 'B+', 'B', 'C+', 'C', 'D']),
                'green_building_certification': random.choice(['LEED Platinum', 'LEED Gold', 'LEED Silver', 'BREEAM', 'None']),
                'automation_systems': {
                    'hvac_control': random.choice([True, False]),
                    'lighting_control': random.choice([True, False]),
                    'security_system': random.choice([True, False]),
                    'fire_safety_system': True,
                    'access_control': random.choice([True, False])
                },
                'hvac_systems': [f'HVAC_{random.randint(1, IOT_SCALE_FACTORS["hvac_systems"]):04d}' for _ in range(random.randint(1, 5))],
                'electrical_systems': {
                    'main_voltage': random.choice(['120V/240V', '277V/480V', '120V/208V']),
                    'backup_power': random.choice(['Generator', 'UPS', 'Battery', 'None']),
                    'renewable_energy': random.choice(['Solar', 'Wind', 'Geothermal', 'None'])
                },
                'water_systems': {
                    'potable_water': True,
                    'process_water': random.choice([True, False]),
                    'cooling_water': random.choice([True, False]),
                    'fire_suppression': True
                },
                'waste_management': {
                    'recycling_program': random.choice([True, False]),
                    'hazardous_waste_handling': random.choice([True, False]),
                    'composting': random.choice([True, False])
                },
                'smart_building_features': random.choice([
                    ['IoT Sensors', 'Energy Management', 'Predictive Maintenance'],
                    ['Automated Controls', 'Real-time Monitoring'],
                    ['AI-based Optimization', 'Digital Twin'],
                    ['Basic Automation']
                ]),
                'maintenance_contract': {
                    'provider': fake.company(),
                    'contract_type': random.choice(['Full Service', 'Preventive Only', 'Emergency Only']),
                    'contract_expiry': fake.date_time_between(start_date='now', end_date='+3y')
                },
                'insurance_info': {
                    'provider': fake.company(),
                    'policy_number': f'POL{random.randint(100000, 999999)}',
                    'coverage_amount': round(random.uniform(1000000, 50000000), 2)
                },
                'operational_status': random.choice(['Fully Operational', 'Partially Operational', 'Under Renovation']),
                'created_date': datetime.datetime.now(datetime.timezone.utc)
            }
            buildings_data.append(doc)
            
            if len(buildings_data) >= 300:
                self.db.building_systems_master.insert_many(buildings_data)
                buildings_data = []
                
        if buildings_data:
            self.db.building_systems_master.insert_many(buildings_data)

    def _populate_utility_systems_master(self):
        """Populate utility systems master data"""
        print("  📊 Populating utility systems master...")
        
        utility_data = []
        
        for i in range(IOT_SCALE_FACTORS['utility_systems']):
            utility_type = random.choice(['Electrical', 'Water', 'Gas', 'Steam', 'Compressed Air', 'Chilled Water'])
            
            doc = {
                'utility_id': f'UTIL_{i+1:05d}',
                'utility_name': f'{utility_type} System {i+1:05d}',
                'utility_type': utility_type,
                'service_area': random.choice(['Plant 1', 'Plant 2', 'Complex A', 'Complex B', 'Entire Facility']),
                'capacity_rating': round(random.uniform(100, 10000), 2),
                'capacity_unit': self._get_utility_unit(utility_type),
                'installation_date': fake.date_time_between(start_date='-20y', end_date='-1y'),
                'manufacturer': random.choice(['Siemens', 'GE', 'ABB', 'Schneider', 'Honeywell']),
                'model_number': f'Model-{random.randint(1000, 9999)}',
                'supply_source': self._get_supply_source(utility_type),
                'distribution_network': {
                    'primary_feeders': random.randint(2, 8),
                    'secondary_distribution': random.randint(5, 20),
                    'monitoring_points': random.randint(10, 100)
                },
                'redundancy_level': random.choice(['N+1', 'N+2', '2N', 'None']),
                'backup_systems': random.choice([True, False]),
                'emergency_procedures': f'Emergency procedure {fake.uuid4()[:8]}',
                'maintenance_schedule': random.choice(['Daily', 'Weekly', 'Monthly', 'Quarterly']),
                'service_provider': fake.company(),
                'regulatory_compliance': random.choice([
                    ['OSHA', 'EPA'],
                    ['NFPA', 'ASME'],
                    ['IEEE', 'ANSI'],
                    ['Local Codes']
                ]),
                'metering_systems': [f'METER_{random.randint(1, 10000):05d}' for _ in range(random.randint(2, 8))],
                'cost_center': f'CC_{random.randint(1000, 9999)}',
                'annual_consumption': round(random.uniform(100000, 10000000), 2),
                'peak_demand': round(random.uniform(500, 5000), 2),
                'efficiency_rating': round(random.uniform(75, 95), 2),
                'environmental_impact': {
                    'carbon_footprint': round(random.uniform(100, 10000), 2),
                    'water_usage': round(random.uniform(1000, 100000), 2),
                    'waste_generation': round(random.uniform(10, 1000), 2)
                },
                'operational_status': random.choice(['Normal', 'Reduced Capacity', 'Maintenance Mode']),
                'created_date': datetime.datetime.now(datetime.timezone.utc)
            }
            utility_data.append(doc)
            
            if len(utility_data) >= 300:
                self.db.utility_systems_master.insert_many(utility_data)
                utility_data = []
                
        if utility_data:
            self.db.utility_systems_master.insert_many(utility_data)

    def _populate_energy_meters_master(self):
        """Populate energy meters master data"""
        print("  📊 Populating energy meters master...")
        
        # Get utility systems for reference
        utility_systems = list(self.db.utility_systems_master.find({'utility_type': 'Electrical'}, {'utility_id': 1}))
        
        meters_data = []
        
        for i in range(IOT_SCALE_FACTORS['energy_meters']):
            utility_system = random.choice(utility_systems) if utility_systems else None
            
            doc = {
                'meter_id': f'EM_{i+1:06d}',
                'meter_name': f'Energy Meter {i+1:06d}',
                'meter_type': random.choice(['Main', 'Sub', 'Check', 'Feeder']),
                'utility_system_id': utility_system['utility_id'] if utility_system else f'UTIL_{random.randint(1, 1200):05d}',
                'location': f'Panel {random.randint(1, 100)}-{random.randint(1, 20)}',
                'building_id': f'BLD_{random.randint(1, IOT_SCALE_FACTORS["building_systems"]):05d}',
                'installation_date': fake.date_time_between(start_date='-15y', end_date='-1y'),
                'manufacturer': random.choice(['Schneider Electric', 'GE', 'Siemens', 'ABB', 'Eaton']),
                'model_number': f'Model-{random.randint(1000, 9999)}',
                'serial_number': fake.uuid4()[:16],
                'meter_class': random.choice(['0.2S', '0.5S', '1.0', '2.0']),
                'voltage_rating': random.choice(['120V', '240V', '480V', '4160V', '13.8kV']),
                'current_rating': random.choice(['5A', '100A', '200A', '400A', '800A', '1600A']),
                'measurement_parameters': random.choice([
                    ['kWh', 'kVAh', 'kVArh', 'kW', 'kVA', 'kVAr'],
                    ['kWh', 'kW', 'PF', 'Voltage', 'Current'],
                    ['kWh', 'kVAh', 'kW', 'kVA', 'THD'],
                    ['kWh', 'kW']
                ]),
                'communication_protocol': random.choice(['Modbus RTU', 'Modbus TCP', 'BACnet', 'DNP3', 'Ethernet']),
                'data_logging_interval': random.choice(['1 minute', '5 minutes', '15 minutes', '30 minutes']),
                'remote_readable': random.choice([True, False]),
                'calibration_date': fake.date_time_between(start_date='-2y', end_date='now'),
                'calibration_due_date': fake.date_time_between(start_date='now', end_date='+2y'),
                'accuracy_class': random.choice(['±0.2%', '±0.5%', '±1.0%', '±2.0%']),
                'ct_ratio': random.choice(['1:1', '5:5', '100:5', '200:5', '400:5', '800:5']),
                'pt_ratio': random.choice(['1:1', '120:120', '480:120', '4160:120']),
                'billing_meter': random.choice([True, False]),
                'demand_measurement': random.choice([True, False]),
                'power_quality_monitoring': random.choice([True, False]),
                'alarm_capabilities': random.choice([True, False]),
                'data_retention_period': random.choice(['30 days', '90 days', '1 year', '2 years']),
                'maintenance_schedule': random.choice(['Annual', 'Semi-Annual', 'Quarterly']),
                'service_provider': fake.company(),
                'warranty_expiry': fake.date_time_between(start_date='now', end_date='+5y'),
                'operational_status': random.choice(['Active', 'Standby', 'Out of Service']),
                'created_date': datetime.datetime.now(datetime.timezone.utc)
            }
            meters_data.append(doc)
            
            if len(meters_data) >= 1000:
                self.db.energy_meters_master.insert_many(meters_data)
                meters_data = []
                
        if meters_data:
            self.db.energy_meters_master.insert_many(meters_data)

    def _populate_water_systems_master(self):
        """Populate water systems master data"""
        print("  📊 Populating water systems master...")
        
        water_data = []
        
        for i in range(IOT_SCALE_FACTORS['water_systems']):
            system_type = random.choice(['Potable Water', 'Process Water', 'Cooling Water', 'Fire Suppression', 'Wastewater'])
            
            doc = {
                'system_id': f'WS_{i+1:05d}',
                'system_name': f'{system_type} System {i+1:05d}',
                'system_type': system_type,
                'water_source': random.choice(['Municipal', 'Well', 'Surface Water', 'Recycled', 'Mixed']),
                'treatment_level': random.choice(['None', 'Basic Filtration', 'RO', 'Deionization', 'Full Treatment']),
                'storage_capacity': round(random.uniform(1000, 100000), 2),
                'storage_unit': 'gallons',
                'flow_rate_capacity': round(random.uniform(10, 5000), 2),
                'flow_unit': 'GPM',
                'pressure_rating': round(random.uniform(30, 150), 2),
                'pressure_unit': 'PSI',
                'installation_date': fake.date_time_between(start_date='-25y', end_date='-1y'),
                'distribution_network': {
                    'main_lines': random.randint(1, 5),
                    'branch_lines': random.randint(5, 25),
                    'service_points': random.randint(10, 200)
                },
                'pumping_stations': random.randint(1, 5),
                'backup_systems': random.choice([True, False]),
                'water_quality_monitoring': {
                    'ph_monitoring': random.choice([True, False]),
                    'chlorine_monitoring': random.choice([True, False]),
                    'turbidity_monitoring': random.choice([True, False]),
                    'bacterial_testing': random.choice([True, False])
                },
                'filtration_systems': random.choice([
                    ['Sediment Filter', 'Carbon Filter'],
                    ['RO System', 'UV Sterilizer'],
                    ['Ion Exchange', 'Activated Carbon'],
                    ['None']
                ]),
                'chemical_treatment': random.choice([
                    ['Chlorination', 'pH Adjustment'],
                    ['Corrosion Inhibitor', 'Scale Inhibitor'],
                    ['Biocide Treatment'],
                    ['None']
                ]),
                'metering_points': [f'WM_{random.randint(1, 1000):05d}' for _ in range(random.randint(2, 10))],
                'leak_detection_system': random.choice([True, False]),
                'emergency_shutoff_valves': random.randint(2, 10),
                'regulatory_compliance': random.choice([
                    ['EPA Safe Drinking Water Act', 'State Regulations'],
                    ['Industrial Pretreatment Standards'],
                    ['Local Water Authority Requirements'],
                    ['Environmental Discharge Permits']
                ]),
                'water_recycling': random.choice([True, False]),
                'annual_consumption': round(random.uniform(100000, 10000000), 2),
                'peak_demand': round(random.uniform(500, 2000), 2),
                'water_cost_per_unit': round(random.uniform(0.01, 0.10), 4),
                'maintenance_schedule': random.choice(['Weekly', 'Monthly', 'Quarterly']),
                'service_provider': fake.company(),
                'environmental_impact': {
                    'discharge_permit': f'PERMIT_{random.randint(10000, 99999)}',
                    'discharge_limits': {
                        'bod': round(random.uniform(10, 50), 2),
                        'tss': round(random.uniform(15, 60), 2),
                        'ph_range': '6.5-8.5'
                    }
                },
                'operational_status': random.choice(['Normal', 'Conservation Mode', 'Emergency Mode']),
                'created_date': datetime.datetime.now(datetime.timezone.utc)
            }
            water_data.append(doc)
            
            if len(water_data) >= 150:
                self.db.water_systems_master.insert_many(water_data)
                water_data = []
                
        if water_data:
            self.db.water_systems_master.insert_many(water_data)

    def _populate_seasonal_patterns(self):
        """Populate seasonal patterns"""
        print("  📊 Populating seasonal patterns...")
        
        # Get geographic locations for reference
        geo_locations = list(self.db.geographic_master.find({}, {'location_id': 1, 'climate_zone': 1}))
        
        patterns_data = []
        seasons = ['Spring', 'Summer', 'Fall', 'Winter']
        
        for location in geo_locations[:100]:  # Limit to first 100 locations
            for season in seasons:
                doc = {
                    'pattern_id': f'SP_{season}_{location["location_id"]}',
                    'season_name': season,
                    'location_id': location['location_id'],
                    'climate_zone': location.get('climate_zone', 'Temperate'),
                    'duration_months': self._get_season_duration(season, location.get('climate_zone', 'Temperate')),
                    'temperature_profile': {
                        'average': self._get_seasonal_temperature(season, location.get('climate_zone', 'Temperate')),
                        'min': self._get_seasonal_temperature(season, location.get('climate_zone', 'Temperate')) - random.uniform(5, 15),
                        'max': self._get_seasonal_temperature(season, location.get('climate_zone', 'Temperate')) + random.uniform(5, 15),
                        'variation': round(random.uniform(5, 20), 2),
                        'unit': 'Celsius'
                    },
                    'precipitation_pattern': {
                        'level': random.choice(['Very Low', 'Low', 'Medium', 'High', 'Very High']),
                        'frequency': random.choice(['Rare', 'Occasional', 'Regular', 'Frequent']),
                        'type': random.choice(['Rain', 'Snow', 'Mixed', 'Dry']),
                        'average_monthly': round(random.uniform(0, 200), 2),
                        'unit': 'mm'
                    },
                    'humidity_pattern': {
                        'level': random.choice(['Low', 'Medium', 'High']),
                        'average': round(random.uniform(30, 90), 1),
                        'variation': round(random.uniform(10, 30), 1),
                        'unit': 'percent'
                    },
                    'wind_patterns': {
                        'intensity': random.choice(['Calm', 'Light', 'Moderate', 'Strong']),
                        'average_speed': round(random.uniform(5, 25), 1),
                        'dominant_direction': random.choice(['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW']),
                        'variability': random.choice(['Low', 'Medium', 'High']),
                        'unit': 'km/h'
                    },
                    'daylight_characteristics': {
                        'hours': round(random.uniform(8, 16), 2),
                        'solar_intensity': random.choice(['Low', 'Medium', 'High']),
                        'uv_index_range': f"{random.randint(1, 3)}-{random.randint(8, 11)}"
                    },
                    'weather_events': {
                        'storm_frequency': random.choice(['Rare', 'Occasional', 'Frequent']),
                        'frost_occurrence': random.choice(['Never', 'Rare', 'Common']) if season in ['Fall', 'Winter'] else 'Never',
                        'extreme_events': random.choice(['Heat Waves', 'Cold Snaps', 'Drought', 'Flooding', 'None'])
                    },
                    'biological_indicators': {
                        'growing_season': season in ['Spring', 'Summer'],
                        'vegetation_state': random.choice(['Dormant', 'Budding', 'Growing', 'Flowering', 'Fruiting', 'Senescent']),
                        'wildlife_activity': random.choice(['Low', 'Medium', 'High'])
                    },
                    'human_activities': {
                        'energy_demand_pattern': random.choice(['Low', 'Medium', 'High', 'Peak']),
                        'industrial_impact': random.choice(['Minimal', 'Moderate', 'Significant']),
                        'transportation_effects': random.choice(['None', 'Minor', 'Major']),
                        'agricultural_activity': random.choice(['Dormant', 'Planting', 'Growing', 'Harvest']),
                        'tourism_level': random.choice(['Off-Season', 'Shoulder', 'Peak'])
                    },
                    'health_environmental_factors': {
                        'air_quality_typical': random.choice(['Good', 'Moderate', 'Poor']),
                        'allergen_levels': random.choice(['Low', 'Medium', 'High']),
                        'disease_risk_factors': random.choice(['Low Risk', 'Medium Risk', 'High Risk']),
                        'comfort_index': round(random.uniform(3, 9), 1)
                    },
                    'infrastructure_considerations': {
                        'maintenance_requirements': random.choice(['Low', 'Medium', 'High']),
                        'operational_challenges': random.choice(['Minimal', 'Moderate', 'Significant']),
                        'equipment_performance_impact': random.choice(['Positive', 'Neutral', 'Negative'])
                    },
                    'created_date': datetime.datetime.now(datetime.timezone.utc)
                }
                patterns_data.append(doc)
                
                if len(patterns_data) >= 200:
                    self.db.seasonal_patterns.insert_many(patterns_data)
                    patterns_data = []
                    
        if patterns_data:
            self.db.seasonal_patterns.insert_many(patterns_data)

    def _populate_climate_impact_factors(self):
        """Populate climate impact factors"""
        print("  📊 Populating climate impact factors...")
        
        factors_data = []
        
        impact_categories = ['Temperature', 'Precipitation', 'Wind', 'Humidity', 'Solar Radiation', 'Air Quality']
        impact_types = ['Physical', 'Economic', 'Social', 'Environmental', 'Operational']
        
        for i in range(1000):
            category = random.choice(impact_categories)
            impact_type = random.choice(impact_types)
            
            doc = {
                'factor_id': f'CIF_{i+1:04d}',
                'factor_name': f'{category} Impact on {impact_type} Systems',
                'impact_category': category,
                'impact_type': impact_type,
                'severity_rating': random.choice(['Low', 'Medium', 'High', 'Critical']),
                'probability_occurrence': round(random.uniform(0.1, 1.0), 3),
                'confidence_level': round(random.uniform(0.6, 0.95), 3),
                'temporal_characteristics': {
                    'scale': random.choice(['Short-term', 'Medium-term', 'Long-term', 'Permanent']),
                    'onset_time': random.choice(['Immediate', 'Hours', 'Days', 'Weeks', 'Months']),
                    'duration': random.choice(['Minutes', 'Hours', 'Days', 'Months', 'Years']),
                    'reversibility': random.choice(['Reversible', 'Partially Reversible', 'Irreversible'])
                },
                'spatial_characteristics': {
                    'scale': random.choice(['Local', 'Regional', 'National', 'Global']),
                    'affected_area': round(random.uniform(1, 10000), 2),
                    'area_unit': 'square_km',
                    'population_affected': random.randint(100, 10000000)
                },
                'affected_sectors': random.choice([
                    ['Manufacturing', 'Energy'],
                    ['Agriculture', 'Water Resources'],
                    ['Transportation', 'Buildings'],
                    ['Health', 'Ecosystems'],
                    ['Tourism', 'Insurance']
                ]),
                'impact_mechanisms': {
                    'direct_effects': fake.sentence(),
                    'indirect_effects': fake.sentence(),
                    'cascading_effects': fake.sentence(),
                    'threshold_effects': random.choice([True, False])
                },
                'quantitative_impacts': {
                    'economic_cost': round(random.uniform(1000, 10000000), 2),
                    'cost_unit': 'USD',
                    'productivity_change': round(random.uniform(-50, 20), 2),
                    'efficiency_change': round(random.uniform(-30, 15), 2),
                    'resource_consumption_change': round(random.uniform(-20, 50), 2)
                },
                'adaptation_measures': {
                    'structural_measures': random.choice([
                        ['Infrastructure Hardening', 'Backup Systems'],
                        ['Protective Barriers', 'Redundant Systems'],
                        ['Enhanced Design Standards']
                    ]),
                    'non_structural_measures': random.choice([
                        ['Early Warning Systems', 'Emergency Procedures'],
                        ['Training Programs', 'Policy Changes'],
                        ['Insurance Coverage', 'Risk Management']
                    ]),
                    'adaptation_cost': round(random.uniform(10000, 1000000), 2),
                    'implementation_time': random.choice(['Weeks', 'Months', 'Years']),
                    'effectiveness': round(random.uniform(0.3, 0.9), 2)
                },
                'vulnerability_assessment': {
                    'exposure_level': random.choice(['Low', 'Medium', 'High']),
                    'sensitivity_level': random.choice(['Low', 'Medium', 'High']),
                    'adaptive_capacity': random.choice(['Low', 'Medium', 'High']),
                    'overall_vulnerability': random.choice(['Low', 'Medium', 'High', 'Critical'])
                },
                'resilience_factors': {
                    'system_redundancy': random.choice(['None', 'Limited', 'Moderate', 'High']),
                    'recovery_capability': random.choice(['Poor', 'Fair', 'Good', 'Excellent']),
                    'learning_capacity': random.choice(['Low', 'Medium', 'High']),
                    'social_capital': random.choice(['Weak', 'Moderate', 'Strong'])
                },
                'monitoring_requirements': {
                    'key_indicators': random.choice([
                        ['Temperature', 'Humidity'],
                        ['Precipitation', 'Wind Speed'],
                        ['System Performance', 'Error Rates'],
                        ['Economic Indicators', 'Social Metrics']
                    ]),
                    'monitoring_frequency': random.choice(['Continuous', 'Hourly', 'Daily', 'Weekly']),
                    'data_quality_requirements': random.choice(['High', 'Medium', 'Low']),
                    'alert_thresholds': f'Threshold set at {random.randint(80, 95)}% confidence level'
                },
                'uncertainty_analysis': {
                    'data_uncertainty': random.choice(['Low', 'Medium', 'High']),
                    'model_uncertainty': random.choice(['Low', 'Medium', 'High']),
                    'scenario_uncertainty': random.choice(['Low', 'Medium', 'High']),
                    'overall_uncertainty': random.choice(['Low', 'Medium', 'High'])
                },
                'stakeholder_relevance': {
                    'policy_relevance': random.choice(['High', 'Medium', 'Low']),
                    'business_relevance': random.choice(['High', 'Medium', 'Low']),
                    'public_interest': random.choice(['High', 'Medium', 'Low']),
                    'scientific_interest': random.choice(['High', 'Medium', 'Low'])
                },
                'research_status': {
                    'scientific_consensus': random.choice(['Strong', 'Moderate', 'Weak', 'Emerging']),
                    'research_priority': random.choice(['High', 'Medium', 'Low']),
                    'knowledge_gaps': fake.sentence(),
                    'ongoing_studies': random.randint(0, 10)
                },
                'update_information': {
                    'last_assessment': fake.date_time_between(start_date='-2y', end_date='now'),
                    'update_frequency': random.choice(['Annual', 'Bi-annual', 'As-needed']),
                    'next_review_date': fake.date_time_between(start_date='now', end_date='+2y'),
                    'version': f'v{random.randint(1, 5)}.{random.randint(0, 9)}'
                },
                'created_date': datetime.datetime.now(datetime.timezone.utc)
            }
            factors_data.append(doc)
            
            if len(factors_data) >= 200:
                self.db.climate_impact_factors.insert_many(factors_data)
                factors_data = []
                
        if factors_data:
            self.db.climate_impact_factors.insert_many(factors_data)

    def _populate_equipment_telemetry(self):
        """Populate equipment telemetry time-series data"""
        print("  📊 Populating equipment telemetry...")
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        # Equipment types and their typical parameters
        equipment_types = {
            'CNC_Machine': ['spindle_speed', 'feed_rate', 'coolant_temperature', 'vibration', 'power_consumption'],
            'Pump': ['flow_rate', 'pressure', 'temperature', 'vibration', 'power_consumption'],
            'Compressor': ['pressure', 'temperature', 'vibration', 'oil_level', 'power_consumption'],
            'Motor': ['temperature', 'vibration', 'current', 'power_factor', 'speed'],
            'Conveyor': ['speed', 'load', 'temperature', 'vibration', 'power_consumption']
        }
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            telemetry_data = []
            
            # Every 5 minutes
            for reading in range(288):
                timestamp = current_date + datetime.timedelta(minutes=reading * 5)
                
                # Generate telemetry for 1000 pieces of equipment
                for equipment_num in range(1000):
                    equipment_id = f'MACH_{equipment_num+1:06d}'
                    equipment_type = random.choice(list(equipment_types.keys()))
                    parameters = equipment_types[equipment_type]
                    
                    telemetry_values = {}
                    for param in parameters:
                        telemetry_values[param] = self._generate_equipment_parameter_value(param, timestamp)
                    
                    doc = {
                        'equipment_id': equipment_id,
                        'equipment_type': equipment_type,
                        'timestamp': timestamp,
                        'telemetry_data': telemetry_values,
                        'operational_status': random.choice(['Running', 'Idle', 'Maintenance', 'Fault']),
                        'operating_mode': random.choice(['Auto', 'Manual', 'Semi-Auto']),
                        'cycle_count': random.randint(0, 10000),
                        'runtime_hours': round(random.uniform(0, 8760), 2),
                        'alarm_count': random.randint(0, 5),
                        'warning_count': random.randint(0, 10),
                        'maintenance_due_hours': random.randint(0, 500),
                        'efficiency_rating': round(random.uniform(70, 95), 2),
                        'production_count': random.randint(0, 1000),
                        'quality_index': round(random.uniform(85, 99.5), 2),
                        'location_id': f'GEO_{random.randint(1, 100):06d}',
                        'data_quality': random.choice(['Good', 'Fair', 'Poor']),
                        'communication_status': random.choice(['Online', 'Offline', 'Intermittent'])
                    }
                    telemetry_data.append(doc)
                    
                    if len(telemetry_data) >= 5000:
                        self.db.equipment_telemetry.insert_many(telemetry_data)
                        telemetry_data = []
                        
            if telemetry_data:
                self.db.equipment_telemetry.insert_many(telemetry_data)

    def _populate_process_data_streams(self):
        """Populate process data streams"""  
        print("  📊 Populating process data streams...")
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        # Process types and their parameters
        process_types = {
            'Chemical_Reaction': ['temperature', 'pressure', 'ph', 'concentration', 'flow_rate'],
            'Heat_Treatment': ['temperature', 'time', 'atmosphere', 'cooling_rate'],
            'Mixing_Process': ['speed', 'torque', 'temperature', 'viscosity', 'blend_ratio'],
            'Filtration': ['pressure_drop', 'flow_rate', 'temperature', 'efficiency'],
            'Distillation': ['temperature', 'pressure', 'reflux_ratio', 'purity', 'yield']
        }
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            process_data = []
            
            # Every 2 minutes for higher frequency process data
            for reading in range(720):
                timestamp = current_date + datetime.timedelta(minutes=reading * 2)
                
                # Generate data for 500 processes
                for process_num in range(500):
                    process_id = f'PROC_{process_num+1:05d}'
                    process_type = random.choice(list(process_types.keys()))
                    parameters = process_types[process_type]
                    
                    process_values = {}
                    for param in parameters:
                        process_values[param] = self._generate_process_parameter_value(param, timestamp)
                    
                    doc = {
                        'process_id': process_id,
                        'process_name': f'{process_type.replace("_", " ")} {process_num+1}',
                        'process_type': process_type,
                        'timestamp': timestamp,
                        'process_parameters': process_values,
                        'batch_id': f'BATCH_{random.randint(100000, 999999)}',
                        'recipe_id': f'RECIPE_{random.randint(1000, 9999)}',
                        'process_stage': random.choice(['Preparation', 'Reaction', 'Separation', 'Purification', 'Packaging']),
                        'control_mode': random.choice(['Automatic', 'Manual', 'Semi-Automatic']),
                        'setpoint_deviation': round(random.uniform(-5, 5), 2),
                        'process_efficiency': round(random.uniform(75, 98), 2),
                        'quality_parameters': {
                            'yield': round(random.uniform(85, 99), 2),
                            'purity': round(random.uniform(95, 99.9), 2),
                            'consistency': random.choice(['Excellent', 'Good', 'Acceptable', 'Poor'])
                        },
                        'alarm_status': random.choice(['Normal', 'Warning', 'Alarm']),
                        'operator_id': f'OP_{random.randint(1, 100):03d}',
                        'location_id': f'GEO_{random.randint(1, 50):06d}',
                        'equipment_list': [f'MACH_{random.randint(1, 1000):06d}' for _ in range(random.randint(2, 5))],
                        'environmental_conditions': {
                            'ambient_temperature': round(random.uniform(18, 30), 2),
                            'humidity': round(random.uniform(40, 70), 1),
                            'atmospheric_pressure': round(random.uniform(995, 1015), 2)
                        }
                    }
                    process_data.append(doc)
                    
                    if len(process_data) >= 3000:
                        self.db.process_data_streams.insert_many(process_data)
                        process_data = []
                        
            if process_data:
                self.db.process_data_streams.insert_many(process_data)

    def _get_utility_unit(self, utility_type):
        """Get appropriate unit for utility type"""
        units = {
            'Electrical': 'kW',
            'Water': 'GPM',
            'Gas': 'SCFH',
            'Steam': 'lb/hr',
            'Compressed Air': 'SCFM',
            'Chilled Water': 'GPM'
        }
        return units.get(utility_type, 'units')

    def _get_supply_source(self, utility_type):
        """Get supply source for utility type"""
        sources = {
            'Electrical': random.choice(['Grid', 'Solar', 'Generator', 'Combined']),
            'Water': random.choice(['Municipal', 'Well', 'Surface', 'Recycled']),
            'Gas': random.choice(['Pipeline', 'Tank', 'On-site Generation']),
            'Steam': random.choice(['Boiler', 'CHP', 'Waste Heat Recovery']),
            'Compressed Air': random.choice(['Reciprocating', 'Rotary Screw', 'Centrifugal']),
            'Chilled Water': random.choice(['Electric Chiller', 'Absorption Chiller', 'District Cooling'])
        }
        return sources.get(utility_type, 'Unknown')

    def _get_season_duration(self, season, climate_zone):
        """Get season duration based on climate zone"""
        durations = {
            'Tropical': {'Spring': 2, 'Summer': 6, 'Fall': 2, 'Winter': 2},
            'Temperate': {'Spring': 3, 'Summer': 3, 'Fall': 3, 'Winter': 3},
            'Arctic': {'Spring': 2, 'Summer': 3, 'Fall': 2, 'Winter': 5},
            'Desert': {'Spring': 2, 'Summer': 5, 'Fall': 2, 'Winter': 3}
        }
        return durations.get(climate_zone, {'Spring': 3, 'Summer': 3, 'Fall': 3, 'Winter': 3})[season]

    def _get_seasonal_temperature(self, season, climate_zone):
        """Get typical temperature for season and climate zone"""
        temps = {
            'Tropical': {'Spring': 28, 'Summer': 32, 'Fall': 29, 'Winter': 26},
            'Temperate': {'Spring': 15, 'Summer': 25, 'Fall': 12, 'Winter': 2},
            'Arctic': {'Spring': -5, 'Summer': 10, 'Fall': -8, 'Winter': -20},
            'Desert': {'Spring': 25, 'Summer': 40, 'Fall': 22, 'Winter': 15}
        }
        return temps.get(climate_zone, {'Spring': 15, 'Summer': 25, 'Fall': 12, 'Winter': 2})[season]

    def _generate_equipment_parameter_value(self, parameter, timestamp):
        """Generate equipment parameter values"""
        # Add time-based variation
        hour_factor = 1 + 0.1 * math.sin(timestamp.hour * math.pi / 12)
        
        values = {
            'spindle_speed': round(random.uniform(1000, 8000) * hour_factor, 2),
            'feed_rate': round(random.uniform(100, 2000) * hour_factor, 2),
            'coolant_temperature': round(random.uniform(20, 40) * hour_factor, 2),
            'vibration': round(random.uniform(0, 10) * hour_factor, 4),
            'power_consumption': round(random.uniform(5, 50) * hour_factor, 2),
            'flow_rate': round(random.uniform(10, 500) * hour_factor, 2),
            'pressure': round(random.uniform(10, 100) * hour_factor, 2),
            'temperature': round(random.uniform(20, 80) * hour_factor, 2),
            'oil_level': round(random.uniform(20, 100), 2),
            'current': round(random.uniform(10, 200) * hour_factor, 2),
            'power_factor': round(random.uniform(0.8, 1.0), 3),
            'speed': round(random.uniform(100, 3600) * hour_factor, 2),
            'load': round(random.uniform(0, 100), 2)
        }
        return values.get(parameter, round(random.uniform(0, 100) * hour_factor, 2))

    def _generate_process_parameter_value(self, parameter, timestamp):
        """Generate process parameter values"""
        values = {
            'temperature': round(random.uniform(20, 200), 2),
            'pressure': round(random.uniform(1, 50), 2),
            'ph': round(random.uniform(6, 9), 2),
            'concentration': round(random.uniform(10, 95), 2),
            'flow_rate': round(random.uniform(10, 1000), 2),
            'time': round(random.uniform(30, 480), 2),
            'atmosphere': random.choice(['Air', 'Nitrogen', 'Argon', 'Vacuum']),
            'cooling_rate': round(random.uniform(1, 10), 2),
            'speed': round(random.uniform(100, 1000), 2),
            'torque': round(random.uniform(10, 500), 2),
            'viscosity': round(random.uniform(1, 100), 2),
            'blend_ratio': f'{random.randint(1, 10)}:{random.randint(1, 10)}',
            'pressure_drop': round(random.uniform(0.1, 5), 2),
            'efficiency': round(random.uniform(80, 98), 2),
            'reflux_ratio': round(random.uniform(1, 10), 2),
            'purity': round(random.uniform(95, 99.9), 2),
            'yield': round(random.uniform(85, 98), 2)
        }
        return values.get(parameter, round(random.uniform(0, 100), 2))
        
    def _populate_hvac_performance_data(self):
        """Populate HVAC performance time-series data"""
        print("  📊 Populating HVAC performance data...")
        
        # Get HVAC systems for reference
        hvac_systems = list(self.db.hvac_systems_master.find({}, {'hvac_id': 1, 'system_type': 1, 'capacity_rating': 1}))
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            hvac_data = []
            
            # Every minute for HVAC systems
            for minute in range(IOT_SCALE_FACTORS['hvac_readings_per_minute'] * 1440):
                timestamp = current_date + datetime.timedelta(minutes=minute)
                
                # Sample subset of HVAC systems each minute
                systems_sample = random.sample(hvac_systems, min(200, len(hvac_systems)))
                
                for hvac_system in systems_sample:
                    hvac_id = hvac_system['hvac_id']
                    system_type = hvac_system['system_type']
                    capacity = hvac_system['capacity_rating']
                    
                    # Generate realistic HVAC performance data
                    supply_temp = round(random.uniform(55, 75), 2)
                    return_temp = round(supply_temp + random.uniform(5, 15), 2)
                    
                    doc = {
                        'hvac_id': hvac_id,
                        'timestamp': timestamp,
                        'system_type': system_type,
                        'operational_status': random.choice(['Running', 'Standby', 'Maintenance', 'Fault']),
                        'operating_mode': random.choice(['Cooling', 'Heating', 'Ventilation', 'Auto']),
                        'temperature_data': {
                            'supply_air_temp': supply_temp,
                            'return_air_temp': return_temp,
                            'outside_air_temp': round(random.uniform(-10, 40), 2),
                            'mixed_air_temp': round(random.uniform(supply_temp, return_temp), 2),
                            'setpoint_temp': round(random.uniform(68, 76), 2)
                        },
                        'airflow_data': {
                            'supply_airflow': round(random.uniform(capacity * 300, capacity * 400), 2),
                            'return_airflow': round(random.uniform(capacity * 280, capacity * 380), 2),
                            'outside_airflow': round(random.uniform(capacity * 50, capacity * 100), 2),
                            'airflow_unit': 'CFM'
                        },
                        'pressure_data': {
                            'supply_static_pressure': round(random.uniform(0.5, 2.0), 3),
                            'return_static_pressure': round(random.uniform(-0.5, 0.5), 3),
                            'filter_pressure_drop': round(random.uniform(0.1, 1.0), 3),
                            'pressure_unit': 'in WC'
                        },
                        'humidity_data': {
                            'supply_humidity': round(random.uniform(45, 65), 1),
                            'return_humidity': round(random.uniform(40, 70), 1),
                            'outside_humidity': round(random.uniform(20, 90), 1),
                            'humidity_setpoint': round(random.uniform(45, 55), 1),
                            'unit': 'percent_RH'
                        },
                        'energy_data': {
                            'power_consumption': round(random.uniform(capacity * 0.5, capacity * 1.2), 2),
                            'energy_efficiency_ratio': round(random.uniform(10, 15), 2),
                            'power_factor': round(random.uniform(0.85, 0.95), 3),
                            'demand_kw': round(random.uniform(capacity * 0.4, capacity * 1.0), 2)
                        },
                        'equipment_status': {
                            'compressor_status': random.choice(['On', 'Off', 'Cycling']),
                            'fan_status': random.choice(['On', 'Off', 'Variable']),
                            'damper_positions': {
                                'outside_air_damper': round(random.uniform(10, 90), 1),
                                'return_air_damper': round(random.uniform(10, 90), 1),
                                'exhaust_damper': round(random.uniform(0, 50), 1)
                            },
                            'valve_positions': {
                                'cooling_valve': round(random.uniform(0, 100), 1),
                                'heating_valve': round(random.uniform(0, 100), 1)
                            }
                        },
                        'alarm_conditions': {
                            'high_temp_alarm': random.choice([True, False]),
                            'low_temp_alarm': random.choice([True, False]),
                            'filter_alarm': random.choice([True, False]),
                            'fault_alarm': random.choice([True, False])
                        },
                        'maintenance_indicators': {
                            'filter_life_remaining': round(random.uniform(10, 100), 1),
                            'runtime_hours': round(random.uniform(0, 8760), 2),
                            'cycles_count': random.randint(0, 10000),
                            'next_maintenance_hours': random.randint(100, 2000)
                        },
                        'building_id': f'BLD_{random.randint(1, IOT_SCALE_FACTORS["building_systems"]):05d}',
                        'zone_served': f'Zone_{random.randint(1, 20)}',
                        'data_quality': random.choice(['Good', 'Fair', 'Poor'])
                    }
                    hvac_data.append(doc)
                    
                    if len(hvac_data) >= 2000:
                        self.db.hvac_performance_data.insert_many(hvac_data)
                        hvac_data = []
                        
            if hvac_data:
                self.db.hvac_performance_data.insert_many(hvac_data)

    def _populate_energy_consumption_data(self):
        """Populate energy consumption time-series data"""
        print("  📊 Populating energy consumption data...")
        
        # Get energy meters for reference
        energy_meters = list(self.db.energy_meters_master.find({}, {'meter_id': 1, 'meter_type': 1, 'building_id': 1}))
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            energy_data = []
            
            # 12 readings per hour (every 5 minutes)
            for reading in range(24 * IOT_SCALE_FACTORS['energy_readings_per_hour']):
                timestamp = current_date + datetime.timedelta(minutes=reading * 5)
                
                # Generate data for subset of meters each reading
                meters_sample = random.sample(energy_meters, min(500, len(energy_meters)))
                
                for meter in meters_sample:
                    meter_id = meter['meter_id']
                    meter_type = meter['meter_type']
                    building_id = meter['building_id']
                    
                    # Generate realistic energy consumption patterns
                    hour = timestamp.hour
                    is_business_hours = 6 <= hour <= 18
                    base_load = random.uniform(50, 200) if meter_type == 'Main' else random.uniform(10, 100)
                    demand_factor = 1.3 if is_business_hours else 0.7
                    
                    doc = {
                        'meter_id': meter_id,
                        'timestamp': timestamp,
                        'meter_type': meter_type,
                        'building_id': building_id,
                        'energy_measurements': {
                            'active_energy_kwh': round(base_load * demand_factor * random.uniform(0.9, 1.1), 4),
                            'reactive_energy_kvarh': round(base_load * demand_factor * 0.3 * random.uniform(0.8, 1.2), 4),
                            'apparent_energy_kvah': round(base_load * demand_factor * 1.1 * random.uniform(0.9, 1.1), 4),
                            'active_power_kw': round(base_load * demand_factor * random.uniform(0.85, 1.15), 3),
                            'reactive_power_kvar': round(base_load * demand_factor * 0.3 * random.uniform(0.8, 1.2), 3),
                            'apparent_power_kva': round(base_load * demand_factor * 1.1 * random.uniform(0.9, 1.1), 3)
                        },
                        'power_quality': {
                            'power_factor': round(random.uniform(0.85, 0.98), 3),
                            'frequency': round(random.uniform(59.9, 60.1), 2),
                            'voltage_l1': round(random.uniform(115, 125), 2),
                            'voltage_l2': round(random.uniform(115, 125), 2),
                            'voltage_l3': round(random.uniform(115, 125), 2),
                            'current_l1': round(random.uniform(10, 200), 2),
                            'current_l2': round(random.uniform(10, 200), 2),
                            'current_l3': round(random.uniform(10, 200), 2),
                            'thd_voltage': round(random.uniform(1, 5), 2),
                            'thd_current': round(random.uniform(2, 8), 2)
                        },
                        'demand_data': {
                            'peak_demand_kw': round(base_load * demand_factor * 1.2, 3),
                            'avg_demand_kw': round(base_load * demand_factor, 3),
                            'demand_window': '15_minutes',
                            'load_factor': round(random.uniform(0.6, 0.9), 3)
                        },
                        'cost_data': {
                            'energy_cost': round(base_load * demand_factor * 0.12, 4),
                            'demand_cost': round(base_load * demand_factor * 1.2 * 15.0, 2),
                            'total_cost': round((base_load * demand_factor * 0.12) + (base_load * demand_factor * 1.2 * 15.0), 2),
                            'rate_schedule': random.choice(['TOU-A', 'TOU-B', 'Flat', 'Demand'])
                        },
                        'environmental_data': {
                            'co2_emissions_kg': round(base_load * demand_factor * 0.4, 4),
                            'renewable_percentage': round(random.uniform(10, 30), 2),
                            'grid_carbon_intensity': round(random.uniform(0.3, 0.6), 4)
                        },
                        'meter_status': {
                            'communication_status': random.choice(['Online', 'Offline']),
                            'data_quality': random.choice(['Good', 'Fair', 'Poor']),
                            'last_calibration': fake.date_time_between(start_date='-1y', end_date='now'),
                            'battery_status': round(random.uniform(80, 100), 1)
                        },
                        'tariff_period': random.choice(['On-Peak', 'Off-Peak', 'Mid-Peak']),
                        'weather_correlation': {
                            'outside_temperature': round(random.uniform(-10, 40), 2),
                            'cooling_degree_days': max(0, round(random.uniform(65, 85) - random.uniform(-10, 40), 2)),
                            'heating_degree_days': max(0, round(random.uniform(-10, 40) - 65, 2))
                        }
                    }
                    energy_data.append(doc)
                    
                    if len(energy_data) >= 3000:
                        self.db.energy_consumption_data.insert_many(energy_data)
                        energy_data = []
                        
            if energy_data:
                self.db.energy_consumption_data.insert_many(energy_data)

    def _populate_water_usage_data(self):
        """Populate water usage time-series data"""
        print("  📊 Populating water usage data...")
        
        # Get water systems for reference
        water_systems = list(self.db.water_systems_master.find({}, {'system_id': 1, 'system_type': 1, 'flow_rate_capacity': 1}))
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            water_data = []
            
            # 4 readings per hour
            for reading in range(24 * IOT_SCALE_FACTORS['water_readings_per_hour']):
                timestamp = current_date + datetime.timedelta(minutes=reading * 15)
                
                # Generate data for subset of water systems
                systems_sample = random.sample(water_systems, min(300, len(water_systems)))
                
                for system in systems_sample:
                    system_id = system['system_id']
                    system_type = system['system_type']
                    capacity = system.get('flow_rate_capacity', 100)
                    
                    # Generate realistic water usage patterns
                    hour = timestamp.hour
                    is_business_hours = 6 <= hour <= 18
                    base_flow = capacity * random.uniform(0.3, 0.8)
                    demand_factor = 1.2 if is_business_hours else 0.6
                    
                    doc = {
                        'system_id': system_id,
                        'timestamp': timestamp,
                        'system_type': system_type,
                        'flow_measurements': {
                            'instantaneous_flow': round(base_flow * demand_factor * random.uniform(0.8, 1.2), 2),
                            'cumulative_flow': round(random.uniform(10000, 100000), 2),
                            'flow_unit': 'GPM',
                            'totalizer_reading': round(random.uniform(1000000, 10000000), 2)
                        },
                        'pressure_measurements': {
                            'inlet_pressure': round(random.uniform(40, 80), 2),
                            'outlet_pressure': round(random.uniform(35, 75), 2),
                            'differential_pressure': round(random.uniform(2, 10), 2),
                            'pressure_unit': 'PSI'
                        },
                        'quality_measurements': {
                            'ph': round(random.uniform(6.5, 8.5), 2),
                            'turbidity': round(random.uniform(0.1, 2.0), 2),
                            'conductivity': round(random.uniform(200, 800), 2),
                            'chlorine_residual': round(random.uniform(0.2, 2.0), 2),
                            'temperature': round(random.uniform(10, 30), 2)
                        },
                        'system_status': {
                            'pump_status': random.choice(['Running', 'Stopped', 'Auto']),
                            'valve_positions': {
                                'main_valve': round(random.uniform(50, 100), 1),
                                'bypass_valve': round(random.uniform(0, 30), 1),
                                'control_valve': round(random.uniform(40, 90), 1)
                            },
                            'tank_levels': {
                                'storage_tank_level': round(random.uniform(20, 95), 1),
                                'service_tank_level': round(random.uniform(30, 90), 1),
                                'level_unit': 'percent'
                            }
                        },
                        'usage_analysis': {
                            'hourly_usage': round(base_flow * demand_factor * 60, 2),
                            'daily_projection': round(base_flow * demand_factor * 60 * 24, 2),
                            'peak_usage_time': f'{random.randint(8, 17)}:00',
                            'usage_category': random.choice(['Normal', 'High', 'Low', 'Peak'])
                        },
                        'cost_tracking': {
                            'water_cost_per_gallon': round(random.uniform(0.003, 0.008), 5),
                            'sewer_cost_per_gallon': round(random.uniform(0.002, 0.006), 5),
                            'total_cost_per_gallon': round(random.uniform(0.005, 0.014), 5),
                            'estimated_daily_cost': round(base_flow * demand_factor * 60 * 24 * random.uniform(0.005, 0.014), 2)
                        },
                        'environmental_impact': {
                            'source_depletion_rate': round(random.uniform(0.1, 1.0), 4),
                            'treatment_energy_kwh': round(base_flow * demand_factor * 0.002, 4),
                            'wastewater_generation': round(base_flow * demand_factor * 0.8, 2),
                            'recycling_percentage': round(random.uniform(0, 25), 2)
                        },
                        'alarm_conditions': {
                            'low_pressure_alarm': random.choice([True, False]),
                            'high_flow_alarm': random.choice([True, False]),
                            'quality_alarm': random.choice([True, False]),
                            'leak_detection_alarm': random.choice([True, False])
                        },
                        'building_id': f'BLD_{random.randint(1, IOT_SCALE_FACTORS["building_systems"]):05d}',
                        'location_id': f'GEO_{random.randint(1, 100):06d}',
                        'data_quality': random.choice(['Good', 'Fair', 'Poor']),
                        'meter_id': f'WM_{random.randint(1, 1000):05d}'
                    }
                    water_data.append(doc)
                    
                    if len(water_data) >= 2000:
                        self.db.water_usage_data.insert_many(water_data)
                        water_data = []
                        
            if water_data:
                self.db.water_usage_data.insert_many(water_data)  
        
    def _populate_building_automation_data(self):
        """Populate building automation time-series data"""
        print("  📊 Populating building automation data...")
        
        # Get building systems for reference
        building_systems = list(self.db.building_systems_master.find({}, {'building_id': 1, 'building_type': 1, 'automation_systems': 1}))
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            automation_data = []
            
            # Every 30 seconds (2 readings per minute)
            for reading in range(1440 * IOT_SCALE_FACTORS['building_readings_per_minute']):
                timestamp = current_date + datetime.timedelta(seconds=reading * 30)
                
                # Generate data for subset of building systems
                buildings_sample = random.sample(building_systems, min(100, len(building_systems)))
                
                for building in buildings_sample:
                    building_id = building['building_id']
                    building_type = building['building_type']
                    automation_systems = building.get('automation_systems', {})
                    
                    # Generate multiple system readings per building
                    systems = ['hvac_control', 'lighting_control', 'security_system', 'access_control']
                    
                    for system_type in systems:
                        if automation_systems.get(system_type, False):
                            doc = {
                                'building_id': building_id,
                                'system_id': f'{building_id}_{system_type.upper()}',
                                'system_type': system_type,
                                'timestamp': timestamp,
                                'building_type': building_type,
                                'control_data': self._generate_building_control_data(system_type, timestamp),
                                'sensor_data': self._generate_building_sensor_data(system_type, timestamp),
                                'status_data': {
                                    'system_status': random.choice(['Online', 'Offline', 'Maintenance', 'Fault']),
                                    'communication_status': random.choice(['Good', 'Poor', 'Failed']),
                                    'last_command': fake.date_time_between(start_date='-1h', end_date='now'),
                                    'response_time_ms': random.randint(50, 500),
                                    'error_count': random.randint(0, 5)
                                },
                                'energy_data': {
                                    'power_consumption_kw': round(random.uniform(0.5, 50), 3),
                                    'energy_efficiency': round(random.uniform(75, 95), 2),
                                    'demand_response_active': random.choice([True, False]),
                                    'load_shedding_level': random.randint(0, 3)
                                },
                                'occupancy_data': {
                                    'occupancy_detected': random.choice([True, False]),
                                    'occupancy_count': random.randint(0, 100),
                                    'movement_detected': random.choice([True, False]),
                                    'last_occupancy': fake.date_time_between(start_date='-4h', end_date='now')
                                },
                                'environmental_conditions': {
                                    'indoor_temperature': round(random.uniform(68, 76), 2),
                                    'indoor_humidity': round(random.uniform(40, 60), 1),
                                    'indoor_co2': random.randint(400, 1200),
                                    'indoor_air_quality_index': random.randint(0, 150),
                                    'noise_level_db': round(random.uniform(35, 65), 1)
                                },
                                'schedule_data': {
                                    'scheduled_operation': random.choice([True, False]),
                                    'override_active': random.choice([True, False]),
                                    'next_scheduled_event': fake.date_time_between(start_date='now', end_date='+4h'),
                                    'operating_mode': random.choice(['Auto', 'Manual', 'Schedule', 'Override'])
                                },
                                'alarm_data': {
                                    'active_alarms': random.randint(0, 3),
                                    'alarm_priority': random.choice(['None', 'Low', 'Medium', 'High', 'Critical']),
                                    'last_alarm_time': fake.date_time_between(start_date='-24h', end_date='now') if random.random() > 0.7 else None,
                                    'alarm_acknowledged': random.choice([True, False])
                                },
                                'maintenance_data': {
                                    'last_maintenance': fake.date_time_between(start_date='-90d', end_date='now'),
                                    'next_maintenance': fake.date_time_between(start_date='now', end_date='+90d'),
                                    'maintenance_hours': round(random.uniform(0, 1000), 2),
                                    'fault_prediction_score': round(random.uniform(0, 1), 3)
                                },
                                'location_data': {
                                    'floor': random.randint(1, 10),
                                    'zone': f'Zone_{random.randint(1, 20)}',
                                    'room': f'Room_{random.randint(100, 999)}',
                                    'coordinates': {
                                        'x': round(random.uniform(0, 100), 2),
                                        'y': round(random.uniform(0, 100), 2)
                                    }
                                }
                            }
                            automation_data.append(doc)
                            
                            if len(automation_data) >= 1000:
                                self.db.building_automation_data.insert_many(automation_data)
                                automation_data = []
                                
            if automation_data:
                self.db.building_automation_data.insert_many(automation_data)

    def _populate_environmental_monitoring(self):
        """Populate environmental monitoring time-series data"""
        print("  📊 Populating environmental monitoring...")
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            monitoring_data = []
            
            # Every 15 minutes
            for reading in range(96):
                timestamp = current_date + datetime.timedelta(minutes=reading * 15)
                
                # Generate data for environmental monitoring points
                for point_num in range(IOT_SCALE_FACTORS['environmental_monitoring_points']):
                    point_id = f'EMP_{point_num+1:05d}'
                    monitoring_type = random.choice(['Air Quality', 'Water Quality', 'Soil', 'Noise', 'Radiation', 'Waste'])
                    
                    doc = {
                        'monitoring_point_id': point_id,
                        'timestamp': timestamp,
                        'monitoring_type': monitoring_type,
                        'location_id': f'GEO_{random.randint(1, 1000):06d}',
                        'coordinates': {
                            'type': 'Point',
                            'coordinates': [round(random.uniform(-180, 180), 6), round(random.uniform(-90, 90), 6)]
                        },
                        'measurements': self._generate_environmental_measurements(monitoring_type),
                        'regulatory_compliance': {
                            'applicable_standards': self._get_environmental_standards(monitoring_type),
                            'compliance_status': random.choice(['Compliant', 'Non-Compliant', 'Warning']),
                            'exceedances': random.randint(0, 3),
                            'reporting_required': random.choice([True, False])
                        },
                        'quality_assurance': {
                            'data_quality_flag': random.choice(['Valid', 'Questionable', 'Invalid']),
                            'calibration_status': random.choice(['Current', 'Due', 'Overdue']),
                            'instrument_status': random.choice(['Normal', 'Maintenance', 'Fault']),
                            'measurement_uncertainty': round(random.uniform(1, 10), 2)
                        },
                        'weather_correlation': {
                            'temperature': round(random.uniform(-10, 40), 2),
                            'humidity': round(random.uniform(20, 90), 1),
                            'wind_speed': round(random.uniform(0, 25), 1),
                            'wind_direction': random.randint(0, 359),
                            'precipitation': round(random.uniform(0, 10), 2)
                        },
                        'trend_analysis': {
                            'trend_direction': random.choice(['Increasing', 'Decreasing', 'Stable', 'Fluctuating']),
                            'rate_of_change': round(random.uniform(-5, 5), 3),
                            'statistical_significance': random.choice(['High', 'Medium', 'Low']),
                            'seasonal_pattern': random.choice(['Strong', 'Moderate', 'Weak', 'None'])
                        },
                        'source_attribution': {
                            'likely_sources': random.choice([
                                ['Industrial', 'Traffic'],
                                ['Natural', 'Agricultural'],
                                ['Residential', 'Commercial'],
                                ['Point Source', 'Diffuse']
                            ]),
                            'source_strength': random.choice(['High', 'Medium', 'Low']),
                            'transport_distance': random.choice(['Local', 'Regional', 'Long-range'])
                        },
                        'health_impact': {
                            'risk_level': random.choice(['Low', 'Moderate', 'High', 'Very High']),
                            'sensitive_populations': random.choice([
                                ['Children', 'Elderly'],
                                ['Respiratory Patients'],
                                ['Pregnant Women'],
                                ['General Population']
                            ]),
                            'exposure_pathway': random.choice(['Inhalation', 'Ingestion', 'Dermal', 'Multiple'])
                        },
                        'ecosystem_impact': {
                            'ecological_risk': random.choice(['Low', 'Medium', 'High']),
                            'affected_species': random.choice(['None', 'Plants', 'Wildlife', 'Aquatic', 'Multiple']),
                            'habitat_impact': random.choice(['Minimal', 'Moderate', 'Severe']),
                            'biodiversity_index': round(random.uniform(0.3, 1.0), 3)
                        }
                    }
                    monitoring_data.append(doc)
                    
                    if len(monitoring_data) >= 1500:
                        self.db.environmental_monitoring.insert_many(monitoring_data)
                        monitoring_data = []
                        
            if monitoring_data:
                self.db.environmental_monitoring.insert_many(monitoring_data)

    def _populate_environmental_events(self):
        """Populate environmental events"""
        print("  📊 Populating environmental events...")
        
        events_data = []
        event_types = ['Earthquake', 'Flood', 'Storm', 'Drought', 'Heatwave', 'Coldwave', 'Wildfire', 'Tornado']
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            
            # Generate 5-20 environmental events per day
            num_events = random.randint(5, 20)
            
            for event_num in range(num_events):
                event_type = random.choice(event_types)
                event_time = current_date + datetime.timedelta(
                    hours=random.randint(0, 23),
                    minutes=random.randint(0, 59)
                )
                
                doc = {
                    'event_id': f'ENV_EVENT_{day}_{event_num:03d}',
                    'event_type': event_type,
                    'event_subtype': self._get_event_subtype(event_type),
                    'event_date': event_time,
                    'location_data': {
                        'location_id': f'GEO_{random.randint(1, 1000):06d}',
                        'coordinates': {
                            'type': 'Point',
                            'coordinates': [round(random.uniform(-180, 180), 6), round(random.uniform(-90, 90), 6)]
                        },
                        'affected_area_km2': round(random.uniform(1, 10000), 2),
                        'epicenter': f'{round(random.uniform(-90, 90), 4)}, {round(random.uniform(-180, 180), 4)}'
                    },
                    'severity_data': {
                        'severity_level': random.choice(['Minor', 'Moderate', 'Major', 'Severe', 'Catastrophic']),
                        'intensity_scale': self._get_intensity_scale(event_type),
                        'magnitude': round(random.uniform(1, 10), 2),
                        'duration_hours': round(random.uniform(0.5, 168), 2)
                    },
                    'impact_assessment': {
                        'population_affected': random.randint(100, 1000000),
                        'casualties': {
                            'fatalities': random.randint(0, 100),
                            'injuries': random.randint(0, 1000),
                            'missing': random.randint(0, 50)
                        },
                        'displacement': {
                            'evacuated': random.randint(0, 10000),
                            'homeless': random.randint(0, 5000),
                            'sheltered': random.randint(0, 3000)
                        },
                        'economic_impact': {
                            'property_damage_usd': round(random.uniform(10000, 10000000), 2),
                            'business_interruption_usd': round(random.uniform(5000, 5000000), 2),
                            'infrastructure_damage_usd': round(random.uniform(50000, 50000000), 2),
                            'total_economic_loss_usd': round(random.uniform(100000, 100000000), 2)
                        }
                    },
                    'infrastructure_impact': {
                        'power_outages': random.randint(0, 100000),
                        'water_system_disruption': random.choice(['None', 'Minor', 'Moderate', 'Severe']),
                        'transportation_disruption': random.choice(['None', 'Minor', 'Moderate', 'Severe']),
                        'communication_disruption': random.choice(['None', 'Minor', 'Moderate', 'Severe']),
                        'buildings_damaged': random.randint(0, 10000),
                        'critical_facilities_affected': random.randint(0, 50)
                    },
                    'environmental_impact': {
                        'air_quality_impact': random.choice(['None', 'Minor', 'Moderate', 'Severe']),
                        'water_quality_impact': random.choice(['None', 'Minor', 'Moderate', 'Severe']),
                        'soil_contamination': random.choice(['None', 'Minor', 'Moderate', 'Severe']),
                        'wildlife_impact': random.choice(['None', 'Minor', 'Moderate', 'Severe']),
                        'forest_area_affected_km2': round(random.uniform(0, 1000), 2),
                        'water_bodies_affected': random.randint(0, 10)
                    },
                    'response_data': {
                        'first_responders_deployed': random.randint(10, 1000),
                        'response_time_minutes': random.randint(15, 180),
                        'emergency_shelters_opened': random.randint(0, 20),
                        'relief_operations_active': random.choice([True, False]),
                        'international_aid_requested': random.choice([True, False]),
                        'recovery_time_estimate_days': random.randint(1, 365)
                    },
                    'media_coverage': {
                        'coverage_level': random.choice(['Local', 'Regional', 'National', 'International']),
                        'media_mentions': random.randint(10, 10000),
                        'social_media_activity': random.choice(['Low', 'Medium', 'High', 'Viral']),
                        'public_awareness_level': random.choice(['Low', 'Medium', 'High'])
                    },
                    'government_response': {
                        'emergency_declaration': random.choice(['None', 'Local', 'State', 'Federal']),
                        'disaster_funding_usd': round(random.uniform(100000, 10000000), 2),
                        'agencies_involved': random.choice([
                            ['Local Emergency Management'],
                            ['State Emergency Management', 'National Guard'],
                            ['FEMA', 'Red Cross', 'Military'],
                            ['UN', 'International Relief Organizations']
                        ]),
                        'policy_changes': random.choice([True, False])
                    },
                    'lessons_learned': {
                        'preparedness_gaps': fake.sentence(),
                        'response_effectiveness': random.choice(['Poor', 'Fair', 'Good', 'Excellent']),
                        'recommended_improvements': fake.sentence(),
                        'prevention_measures_identified': fake.sentence()
                    },
                    'follow_up_data': {
                        'aftershocks_recorded': random.randint(0, 100) if event_type == 'Earthquake' else 0,
                        'secondary_events': random.choice(['None', 'Landslides', 'Flooding', 'Fires']),
                        'long_term_monitoring_required': random.choice([True, False]),
                        'reconstruction_status': random.choice(['Not Started', 'Planning', 'In Progress', 'Completed'])
                    }
                }
                events_data.append(doc)
                
            if len(events_data) >= 100:
                self.db.environmental_events.insert_many(events_data)
                events_data = []
                
        if events_data:
            self.db.environmental_events.insert_many(events_data)

    def _populate_system_events(self):
        """Populate system events"""
        print("  📊 Populating system events...")
        
        # Get various system IDs for reference
        hvac_systems = list(self.db.hvac_systems_master.find({}, {'hvac_id': 1}))
        building_systems = list(self.db.building_systems_master.find({}, {'building_id': 1}))
        utility_systems = list(self.db.utility_systems_master.find({}, {'utility_id': 1}))
        
        all_systems = []
        all_systems.extend([{'system_id': sys['hvac_id'], 'system_type': 'HVAC'} for sys in hvac_systems])
        all_systems.extend([{'system_id': sys['building_id'], 'system_type': 'Building'} for sys in building_systems])
        all_systems.extend([{'system_id': sys['utility_id'], 'system_type': 'Utility'} for sys in utility_systems])
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        events_data = []
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            
            # Generate 50-200 system events per day
            num_events = random.randint(50, 200)
            
            for event_num in range(num_events):
                system = random.choice(all_systems) if all_systems else {'system_id': f'SYS_{random.randint(1, 1000):05d}', 'system_type': 'Unknown'}
                event_time = current_date + datetime.timedelta(
                    hours=random.randint(0, 23),
                    minutes=random.randint(0, 59),
                    seconds=random.randint(0, 59)
                )
                
                event_type = random.choice(['Startup', 'Shutdown', 'Fault', 'Maintenance', 'Alarm', 'Configuration Change'])
                
                doc = {
                    'event_id': f'SYS_EVENT_{day}_{event_num:05d}',
                    'system_id': system['system_id'],
                    'system_type': system['system_type'],
                    'event_timestamp': event_time,
                    'event_type': event_type,
                    'event_category': random.choice(['Operational', 'Maintenance', 'Security', 'Performance']),
                    'event_severity': random.choice(['Info', 'Warning', 'Error', 'Critical']),
                    'event_description': self._generate_system_event_description(event_type, system['system_type']),
                    'event_details': {
                        'triggered_by': random.choice(['Automatic', 'Manual', 'Scheduled', 'External']),
                        'trigger_condition': fake.sentence(),
                        'affected_components': [f'Component_{random.randint(1, 10)}' for _ in range(random.randint(1, 3))],
                        'parameter_values': {
                            'temperature': round(random.uniform(20, 80), 2),
                            'pressure': round(random.uniform(10, 100), 2),
                            'flow': round(random.uniform(0, 500), 2),
                            'power': round(random.uniform(1, 50), 2)
                        }
                    },
                    'response_data': {
                        'auto_response_taken': random.choice([True, False]),
                        'response_actions': random.choice([
                            ['System Reset'],
                            ['Parameter Adjustment', 'Notification Sent'],
                            ['Emergency Shutdown', 'Maintenance Request'],
                            ['Alarm Acknowledgment', 'Investigation Started']
                        ]),
                        'response_time_seconds': random.randint(1, 300),
                        'operator_notified': random.choice([True, False]),
                        'maintenance_required': random.choice([True, False])
                    },
                    'performance_impact': {
                        'downtime_minutes': random.randint(0, 120),
                        'efficiency_impact_percent': round(random.uniform(-20, 5), 2),
                        'cost_impact_usd': round(random.uniform(0, 10000), 2),
                        'production_impact': random.choice(['None', 'Minor', 'Moderate', 'Severe'])
                    },
                    'resolution_data': {
                        'resolved': random.choice([True, False]),
                        'resolution_time_minutes': random.randint(5, 480),
                        'resolution_method': random.choice(['Automatic', 'Manual', 'Restart', 'Repair']),
                        'resolved_by': fake.name(),
                        'follow_up_required': random.choice([True, False])
                    },
                    'related_events': {
                        'parent_event_id': f'SYS_EVENT_{day-1}_{random.randint(1, 200):05d}' if random.random() > 0.8 else None,
                        'child_events_count': random.randint(0, 5),
                        'cascade_effect': random.choice([True, False]),
                        'correlation_id': f'CORR_{random.randint(1000, 9999)}'
                    },
                    'diagnostic_data': {
                        'diagnostic_code': f'DIAG_{random.randint(1000, 9999)}',
                        'error_code': f'ERR_{random.randint(100, 999)}' if event_type == 'Fault' else None,
                        'system_logs': fake.text(max_nb_chars=100),
                        'sensor_readings_at_event': {
                            'temp_sensor': round(random.uniform(20, 80), 2),
                            'pressure_sensor': round(random.uniform(10, 100), 2),
                            'flow_sensor': round(random.uniform(0, 500), 2)
                        }
                    },
                    'maintenance_correlation': {
                        'last_maintenance_date': fake.date_time_between(start_date='-90d', end_date='now'),
                        'days_since_maintenance': random.randint(1, 90),
                        'maintenance_type': random.choice(['Preventive', 'Corrective', 'Predictive']),
                        'maintenance_effectiveness': random.choice(['Good', 'Fair', 'Poor'])
                    }
                }
                events_data.append(doc)
                
                if len(events_data) >= 1000:
                    self.db.system_events.insert_many(events_data)
                    events_data = []
                    
        if events_data:
            self.db.system_events.insert_many(events_data)

    def _generate_building_control_data(self, system_type, timestamp):
        """Generate building control data based on system type"""
        if system_type == 'hvac_control':
            return {
                'temperature_setpoint': round(random.uniform(68, 76), 1),
                'humidity_setpoint': round(random.uniform(45, 55), 1),
                'fan_speed_percent': round(random.uniform(30, 100), 1),
                'damper_position_percent': round(random.uniform(10, 90), 1),
                'valve_position_percent': round(random.uniform(0, 100), 1)
            }
        elif system_type == 'lighting_control':
            return {
                'brightness_level_percent': round(random.uniform(0, 100), 1),
                'color_temperature_k': random.randint(2700, 6500),
                'occupancy_override': random.choice([True, False]),
                'daylight_harvesting_active': random.choice([True, False]),
                'scene_active': f'Scene_{random.randint(1, 10)}'
            }
        elif system_type == 'security_system':
            return {
                'armed_status': random.choice(['Armed', 'Disarmed', 'Partial']),
                'zone_status': f'Zone_{random.randint(1, 20)}_Active',
                'camera_recording': random.choice([True, False]),
                'motion_sensitivity': random.randint(1, 10),
                'alarm_bypass_active': random.choice([True, False])
            }
        else:
            return {
                'control_mode': random.choice(['Auto', 'Manual']),
                'setpoint': round(random.uniform(0, 100), 2),
                'output_percent': round(random.uniform(0, 100), 1)
            }

    def _generate_building_sensor_data(self, system_type, timestamp):
        """Generate building sensor data based on system type"""
        if system_type == 'hvac_control':
            return {
                'temperature': round(random.uniform(68, 76), 2),
                'humidity': round(random.uniform(40, 60), 1),
                'co2_ppm': random.randint(400, 1200),
                'air_pressure_pa': round(random.uniform(-50, 50), 2),
                'filter_pressure_drop_pa': round(random.uniform(50, 300), 2)
            }
        elif system_type == 'lighting_control':
            return {
                'light_level_lux': random.randint(100, 1000),
                'daylight_level_lux': random.randint(0, 2000),
                'occupancy_detected': random.choice([True, False]),
                'motion_count': random.randint(0, 50),
                'power_consumption_w': round(random.uniform(10, 500), 2)
            }
        elif system_type == 'security_system':
            return {
                'door_status': random.choice(['Open', 'Closed', 'Locked']),
                'motion_detected': random.choice([True, False]),
                'glass_break_detected': random.choice([True, False]),
                'tamper_detected': random.choice([True, False]),
                'signal_strength_dbm': random.randint(-90, -30)
            }
        else:
            return {
                'sensor_value': round(random.uniform(0, 100), 2),
                'sensor_status': random.choice(['Good', 'Fair', 'Poor']),
                'last_calibration': fake.date_time_between(start_date='-1y', end_date='now')
            }
                
    def _populate_alarm_events(self):
        """Populate alarm events"""
        print("  📊 Populating alarm events...")
        
        # Get equipment and systems for reference
        hvac_systems = list(self.db.hvac_systems_master.find({}, {'hvac_id': 1}))
        building_systems = list(self.db.building_systems_master.find({}, {'building_id': 1}))
        utility_systems = list(self.db.utility_systems_master.find({}, {'utility_id': 1}))
        
        all_equipment = []
        all_equipment.extend([{'equipment_id': sys['hvac_id'], 'equipment_type': 'HVAC'} for sys in hvac_systems])
        all_equipment.extend([{'equipment_id': sys['building_id'], 'equipment_type': 'Building'} for sys in building_systems])
        all_equipment.extend([{'equipment_id': sys['utility_id'], 'equipment_type': 'Utility'} for sys in utility_systems])
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        alarm_data = []
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            
            # Generate 20-100 alarm events per day
            num_alarms = random.randint(20, 100)
            
            for alarm_num in range(num_alarms):
                equipment = random.choice(all_equipment) if all_equipment else {
                    'equipment_id': f'MACH_{random.randint(1, 15000):06d}', 
                    'equipment_type': 'Machine'
                }
                
                alarm_time = current_date + datetime.timedelta(
                    hours=random.randint(0, 23),
                    minutes=random.randint(0, 59),
                    seconds=random.randint(0, 59)
                )
                
                alarm_type = random.choice(['Temperature', 'Pressure', 'Vibration', 'Flow', 'Power', 'Communication', 'Safety'])
                alarm_priority = random.choice(['Low', 'Medium', 'High', 'Critical'])
                
                doc = {
                    'alarm_id': f'ALM_{day}_{alarm_num:05d}',
                    'equipment_id': equipment['equipment_id'],
                    'equipment_type': equipment['equipment_type'],
                    'timestamp': alarm_time,
                    'alarm_type': alarm_type,
                    'alarm_category': random.choice(['Process', 'Equipment', 'Safety', 'Environmental', 'Security']),
                    'alarm_priority': alarm_priority,
                    'alarm_severity': random.choice(['Warning', 'Alarm', 'Critical', 'Emergency']),
                    'alarm_status': random.choice(['Active', 'Acknowledged', 'Cleared', 'Suppressed']),
                    'alarm_description': self._generate_alarm_description(alarm_type, equipment['equipment_type']),
                    'trigger_conditions': {
                        'parameter_name': alarm_type.lower(),
                        'actual_value': round(random.uniform(0, 1000), 2),
                        'setpoint_value': round(random.uniform(0, 800), 2),
                        'threshold_value': round(random.uniform(800, 900), 2),
                        'deviation_percent': round(random.uniform(5, 50), 2),
                        'unit': self._get_alarm_unit(alarm_type)
                    },
                    'alarm_details': {
                        'alarm_code': f'ALM_{random.randint(1000, 9999)}',
                        'message': fake.sentence(),
                        'operator_notes': fake.text(max_nb_chars=100),
                        'maintenance_required': random.choice([True, False]),
                        'safety_impact': random.choice(['None', 'Low', 'Medium', 'High']),
                        'environmental_impact': random.choice(['None', 'Minor', 'Moderate', 'Significant'])
                    },
                    'response_data': {
                        'acknowledged_by': fake.name() if random.random() > 0.3 else None,
                        'acknowledged_time': alarm_time + datetime.timedelta(minutes=random.randint(1, 60)) if random.random() > 0.3 else None,
                        'response_time_minutes': random.randint(1, 120),
                        'auto_response_taken': random.choice([True, False]),
                        'corrective_action': random.choice([
                            'Parameter Adjustment',
                            'Equipment Restart',
                            'Maintenance Scheduled',
                            'Manual Override',
                            'System Shutdown'
                        ])
                    },
                    'escalation_data': {
                        'escalated': random.choice([True, False]),
                        'escalation_level': random.choice(['Level 1', 'Level 2', 'Level 3', 'Management']) if random.random() > 0.7 else None,
                        'escalated_to': fake.name() if random.random() > 0.7 else None,
                        'escalation_time': alarm_time + datetime.timedelta(minutes=random.randint(30, 180)) if random.random() > 0.7 else None
                    },
                    'resolution_data': {
                        'resolved': random.choice([True, False]),
                        'resolution_time': alarm_time + datetime.timedelta(minutes=random.randint(15, 480)) if random.random() > 0.6 else None,
                        'resolution_method': random.choice(['Automatic', 'Manual', 'Maintenance', 'Reset']),
                        'resolved_by': fake.name() if random.random() > 0.6 else None,
                        'root_cause': fake.sentence() if random.random() > 0.5 else None
                    },
                    'performance_impact': {
                        'production_affected': random.choice([True, False]),
                        'downtime_minutes': random.randint(0, 240),
                        'cost_impact_usd': round(random.uniform(100, 50000), 2),
                        'quality_impact': random.choice(['None', 'Minor', 'Moderate', 'Severe'])
                    },
                    'location_data': {
                        'location_id': f'GEO_{random.randint(1, 100):06d}',
                        'building_id': f'BLD_{random.randint(1, IOT_SCALE_FACTORS["building_systems"]):05d}',
                        'floor': random.randint(1, 5),
                        'zone': f'Zone_{random.randint(1, 20)}'
                    },
                    'related_alarms': {
                        'parent_alarm_id': f'ALM_{day-1}_{random.randint(1, 100):05d}' if random.random() > 0.8 else None,
                        'child_alarms_count': random.randint(0, 5),
                        'correlation_group': f'CG_{random.randint(1000, 9999)}' if random.random() > 0.7 else None
                    }
                }
                alarm_data.append(doc)
                
                if len(alarm_data) >= 500:
                    self.db.alarm_events.insert_many(alarm_data)
                    alarm_data = []
                    
        if alarm_data:
            self.db.alarm_events.insert_many(alarm_data)

    def _populate_maintenance_events(self):
        """Populate maintenance events"""
        print("  📊 Populating maintenance events...")
        
        # Get equipment for reference
        hvac_systems = list(self.db.hvac_systems_master.find({}, {'hvac_id': 1, 'system_type': 1}))
        building_systems = list(self.db.building_systems_master.find({}, {'building_id': 1, 'building_type': 1}))
        utility_systems = list(self.db.utility_systems_master.find({}, {'utility_id': 1, 'utility_type': 1}))
        
        all_equipment = []
        all_equipment.extend([{'equipment_id': sys['hvac_id'], 'equipment_type': 'HVAC', 'subtype': sys.get('system_type', 'Unknown')} for sys in hvac_systems])
        all_equipment.extend([{'equipment_id': sys['building_id'], 'equipment_type': 'Building', 'subtype': sys.get('building_type', 'Unknown')} for sys in building_systems])
        all_equipment.extend([{'equipment_id': sys['utility_id'], 'equipment_type': 'Utility', 'subtype': sys.get('utility_type', 'Unknown')} for sys in utility_systems])
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        maintenance_data = []
        
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            
            # Generate 10-50 maintenance events per day
            num_events = random.randint(10, 50)
            
            for event_num in range(num_events):
                equipment = random.choice(all_equipment) if all_equipment else {
                    'equipment_id': f'MACH_{random.randint(1, 15000):06d}', 
                    'equipment_type': 'Machine',
                    'subtype': 'Production'
                }
                
                event_time = current_date + datetime.timedelta(
                    hours=random.randint(6, 18),  # Maintenance typically during work hours
                    minutes=random.randint(0, 59)
                )
                
                maintenance_type = random.choice(['Preventive', 'Corrective', 'Predictive', 'Emergency', 'Overhaul'])
                
                doc = {
                    'maintenance_event_id': f'MAINT_{day}_{event_num:05d}',
                    'equipment_id': equipment['equipment_id'],
                    'equipment_type': equipment['equipment_type'],
                    'equipment_subtype': equipment['subtype'],
                    'event_timestamp': event_time,
                    'maintenance_type': maintenance_type,
                    'maintenance_category': random.choice(['Mechanical', 'Electrical', 'Software', 'Calibration', 'Cleaning']),
                    'priority_level': random.choice(['Routine', 'Normal', 'High', 'Critical', 'Emergency']),
                    'work_order_number': f'WO_{random.randint(100000, 999999)}',
                    'planned_maintenance': maintenance_type in ['Preventive', 'Predictive'],
                    'maintenance_details': {
                        'description': self._generate_maintenance_description(maintenance_type, equipment['equipment_type']),
                        'work_performed': fake.text(max_nb_chars=200),
                        'parts_replaced': [f'Part_{random.randint(1000, 9999)}' for _ in range(random.randint(0, 3))],
                        'consumables_used': [f'Consumable_{random.randint(100, 999)}' for _ in range(random.randint(0, 2))],
                        'tools_required': random.choice([
                            ['Wrench Set', 'Multimeter'],
                            ['Torque Wrench', 'Oscilloscope'],
                            ['Grease Gun', 'Alignment Tools'],
                            ['Software Tools', 'Calibration Equipment']
                        ])
                    },
                    'scheduling_data': {
                        'scheduled_start': event_time - datetime.timedelta(hours=random.randint(1, 48)),
                        'actual_start': event_time,
                        'scheduled_duration_hours': round(random.uniform(0.5, 8), 2),
                        'actual_duration_hours': round(random.uniform(0.25, 12), 2),
                        'completion_time': event_time + datetime.timedelta(hours=round(random.uniform(0.25, 12), 2)),
                        'schedule_variance_hours': round(random.uniform(-2, 4), 2)
                    },
                    'personnel_data': {
                        'technician_assigned': fake.name(),
                        'technician_id': f'TECH_{random.randint(1000, 9999)}',
                        'supervisor': fake.name(),
                        'crew_size': random.randint(1, 4),
                        'skill_level_required': random.choice(['Basic', 'Intermediate', 'Advanced', 'Expert']),
                        'certifications_required': random.choice([
                            ['Electrical Safety'],
                            ['Confined Space', 'LOTO'],
                            ['Calibration Certified'],
                            ['Equipment Specific']
                        ])
                    },
                    'cost_data': {
                        'labor_cost_usd': round(random.uniform(100, 2000), 2),
                        'parts_cost_usd': round(random.uniform(0, 5000), 2),
                        'contractor_cost_usd': round(random.uniform(0, 3000), 2),
                        'total_cost_usd': round(random.uniform(100, 10000), 2),
                        'budget_variance_usd': round(random.uniform(-500, 1000), 2)
                    },
                    'performance_impact': {
                        'equipment_downtime_hours': round(random.uniform(0, 24), 2),
                        'production_loss_units': random.randint(0, 1000),
                        'efficiency_improvement_percent': round(random.uniform(-5, 15), 2),
                        'reliability_improvement': random.choice(['Significant', 'Moderate', 'Minor', 'None'])
                    },
                    'compliance_data': {
                        'regulatory_requirement': random.choice([True, False]),
                        'safety_procedure_followed': True,
                        'environmental_consideration': random.choice([True, False]),
                        'documentation_complete': random.choice([True, False]),
                        'inspection_required': random.choice([True, False])
                    },
                    'condition_assessment': {
                        'pre_maintenance_condition': random.choice(['Excellent', 'Good', 'Fair', 'Poor', 'Critical']),
                        'post_maintenance_condition': random.choice(['Excellent', 'Good', 'Fair']),
                        'remaining_useful_life_months': random.randint(1, 60),
                        'next_maintenance_due': fake.date_time_between(start_date='now', end_date='+6m'),
                        'condition_trend': random.choice(['Improving', 'Stable', 'Degrading'])
                    },
                    'quality_metrics': {
                        'first_time_fix': random.choice([True, False]),
                        'rework_required': random.choice([True, False]),
                        'customer_satisfaction': random.randint(1, 5),
                        'technician_feedback': fake.sentence(),
                        'lessons_learned': fake.sentence() if random.random() > 0.7 else None
                    },
                    'related_data': {
                        'related_alarm_id': f'ALM_{day}_{random.randint(1, 100):05d}' if maintenance_type == 'Corrective' else None,
                        'parent_maintenance_id': f'MAINT_{day-30}_{random.randint(1, 50):05d}' if random.random() > 0.8 else None,
                        'follow_up_required': random.choice([True, False]),
                        'warranty_claim': random.choice([True, False])
                    }
                }
                maintenance_data.append(doc)
                
                if len(maintenance_data) >= 300:
                    self.db.maintenance_events.insert_many(maintenance_data)
                    maintenance_data = []
                    
        if maintenance_data:
            self.db.maintenance_events.insert_many(maintenance_data)

    def _populate_energy_efficiency_metrics(self):
        """Populate energy efficiency metrics"""
        print("  📊 Populating energy efficiency metrics...")
        
        # Get systems for reference
        hvac_systems = list(self.db.hvac_systems_master.find({}, {'hvac_id': 1, 'capacity_rating': 1, 'system_type': 1}))
        building_systems = list(self.db.building_systems_master.find({}, {'building_id': 1, 'total_floor_area': 1}))
        utility_systems = list(self.db.utility_systems_master.find({}, {'utility_id': 1, 'utility_type': 1}))
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        efficiency_data = []
        
        # Generate daily efficiency metrics
        for day in range(IOT_SCALE_FACTORS['data_collection_days']):
            current_date = start_date + datetime.timedelta(days=day)
            
            # HVAC System Efficiency Metrics
            for hvac in hvac_systems[:200]:  # Limit to first 200 systems
                hvac_id = hvac['hvac_id']
                capacity = hvac.get('capacity_rating', 100)
                system_type = hvac.get('system_type', 'Unknown')
                
                doc = {
                    'metric_id': f'EFF_HVAC_{day}_{hvac_id}',
                    'system_id': hvac_id,
                    'system_type': 'HVAC',
                    'system_subtype': system_type,
                    'measurement_date': current_date,
                    'measurement_period': 'Daily',
                    'energy_metrics': {
                        'energy_consumption_kwh': round(capacity * random.uniform(12, 24), 2),
                        'cooling_output_tons': round(capacity * random.uniform(0.8, 1.2), 2),
                        'heating_output_mbtu': round(capacity * random.uniform(0.5, 1.5), 2),
                        'energy_efficiency_ratio': round(random.uniform(10, 16), 2),
                        'coefficient_of_performance': round(random.uniform(2.5, 4.5), 2)
                    },
                    'performance_metrics': {
                        'capacity_utilization_percent': round(random.uniform(60, 95), 2),
                        'load_factor': round(random.uniform(0.6, 0.9), 3),
                        'operating_hours': round(random.uniform(12, 24), 2),
                        'cycling_frequency': random.randint(5, 50),
                        'setpoint_deviation_avg': round(random.uniform(0.5, 3.0), 2)
                    },
                    'efficiency_indicators': {
                        'energy_intensity_kwh_per_sqft': round(random.uniform(5, 15), 3),
                        'benchmark_comparison_percent': round(random.uniform(85, 115), 2),
                        'efficiency_trend': random.choice(['Improving', 'Stable', 'Degrading']),
                        'efficiency_rating': random.choice(['Excellent', 'Good', 'Fair', 'Poor']),
                        'improvement_potential_percent': round(random.uniform(0, 25), 2)
                    },
                    'cost_metrics': {
                        'energy_cost_usd': round(capacity * random.uniform(12, 24) * 0.12, 2),
                        'demand_cost_usd': round(capacity * 15.0, 2),
                        'cost_per_ton_hour': round(random.uniform(1, 5), 3),
                        'savings_opportunity_usd': round(random.uniform(100, 5000), 2)
                    },
                    'environmental_metrics': {
                        'carbon_emissions_kg': round(capacity * random.uniform(12, 24) * 0.4, 2),
                        'carbon_intensity_kg_per_kwh': round(random.uniform(0.3, 0.6), 4),
                        'renewable_energy_percent': round(random.uniform(10, 30), 2),
                        'water_usage_gallons': round(capacity * random.uniform(50, 200), 2)
                    },
                    'operational_conditions': {
                        'outside_air_temp_avg': round(random.uniform(-10, 40), 2),
                        'inside_temp_avg': round(random.uniform(68, 76), 2),
                        'humidity_avg_percent': round(random.uniform(40, 60), 1),
                        'occupancy_level_percent': round(random.uniform(50, 90), 2)
                    }
                }
                efficiency_data.append(doc)
                
            # Building System Efficiency Metrics
            for building in building_systems[:100]:  # Limit to first 100 buildings
                building_id = building['building_id']
                floor_area = building.get('total_floor_area', 10000)
                
                doc = {
                    'metric_id': f'EFF_BLD_{day}_{building_id}',
                    'system_id': building_id,
                    'system_type': 'Building',
                    'system_subtype': 'Whole Building',
                    'measurement_date': current_date,
                    'measurement_period': 'Daily',
                    'energy_metrics': {
                        'total_energy_consumption_kwh': round(floor_area * random.uniform(0.8, 1.5), 2),
                        'hvac_energy_percent': round(random.uniform(40, 60), 2),
                        'lighting_energy_percent': round(random.uniform(15, 25), 2),
                        'equipment_energy_percent': round(random.uniform(20, 35), 2),
                        'other_energy_percent': round(random.uniform(5, 15), 2)
                    },
                    'performance_metrics': {
                        'energy_use_intensity_kwh_per_sqft': round(random.uniform(8, 20), 3),
                        'peak_demand_kw': round(floor_area * random.uniform(0.003, 0.008), 2),
                        'load_factor': round(random.uniform(0.5, 0.8), 3),
                        'space_utilization_percent': round(random.uniform(60, 90), 2)
                    },
                    'efficiency_indicators': {
                        'energy_star_score': random.randint(50, 100),
                        'benchmark_comparison_percent': round(random.uniform(80, 120), 2),
                        'efficiency_trend': random.choice(['Improving', 'Stable', 'Degrading']),
                        'certification_level': random.choice(['LEED Platinum', 'LEED Gold', 'LEED Silver', 'Energy Star', 'None'])
                    },
                    'cost_metrics': {
                        'total_energy_cost_usd': round(floor_area * random.uniform(0.8, 1.5) * 0.12, 2),
                        'cost_per_sqft_usd': round(random.uniform(1.5, 4.0), 3),
                        'budget_variance_percent': round(random.uniform(-15, 15), 2),
                        'savings_identified_usd': round(random.uniform(1000, 50000), 2)
                    },
                    'environmental_metrics': {
                        'carbon_footprint_kg': round(floor_area * random.uniform(0.8, 1.5) * 0.4, 2),
                        'carbon_intensity_kg_per_sqft': round(random.uniform(0.02, 0.08), 4),
                        'water_usage_gallons': round(floor_area * random.uniform(0.5, 2.0), 2),
                        'waste_generation_lbs': round(floor_area * random.uniform(0.1, 0.5), 2)
                    }
                }
                efficiency_data.append(doc)
                
            if len(efficiency_data) >= 200:
                self.db.energy_efficiency_metrics.insert_many(efficiency_data)
                efficiency_data = []
                
        if efficiency_data:
            self.db.energy_efficiency_metrics.insert_many(efficiency_data)

    def _populate_environmental_compliance_data(self):
        """Populate environmental compliance data"""
        print("  📊 Populating environmental compliance data...")
        
        # Get facilities and systems for reference
        building_systems = list(self.db.building_systems_master.find({}, {'building_id': 1, 'building_type': 1}))
        utility_systems = list(self.db.utility_systems_master.find({}, {'utility_id': 1, 'utility_type': 1}))
        
        start_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=IOT_SCALE_FACTORS['data_collection_days'])
        compliance_data = []
        
        # Generate weekly compliance reports
        for week in range(IOT_SCALE_FACTORS['data_collection_days'] // 7):
            current_date = start_date + datetime.timedelta(weeks=week)
            
            # Generate compliance data for each facility
            for facility_num in range(50):  # 50 facilities
                facility_id = f'FAC_{facility_num+1:03d}'
                
                doc = {
                    'compliance_id': f'COMP_{week}_{facility_num:03d}',
                    'facility_id': facility_id,
                    'compliance_date': current_date,
                    'reporting_period': 'Weekly',
                    'regulatory_framework': {
                        'primary_regulations': random.choice([
                            ['EPA Clean Air Act', 'EPA Clean Water Act'],
                            ['OSHA Standards', 'EPA RCRA'],
                            ['State Environmental Regulations'],
                            ['Local Air Quality Standards']
                        ]),
                        'permit_numbers': [f'PERMIT_{random.randint(10000, 99999)}' for _ in range(random.randint(2, 5))],
                        'compliance_officer': fake.name(),
                        'last_inspection_date': fake.date_time_between(start_date='-1y', end_date='now')
                    },
                    'air_quality_compliance': {
                        'emissions_monitoring': {
                            'co_emissions_lbs': round(random.uniform(100, 5000), 2),
                            'nox_emissions_lbs': round(random.uniform(50, 2000), 2),
                            'so2_emissions_lbs': round(random.uniform(10, 500), 2),
                            'pm_emissions_lbs': round(random.uniform(20, 800), 2),
                            'voc_emissions_lbs': round(random.uniform(30, 1000), 2)
                        },
                        'permit_limits': {
                            'co_limit_lbs': round(random.uniform(3000, 8000), 2),
                            'nox_limit_lbs': round(random.uniform(1500, 4000), 2),
                            'so2_limit_lbs': round(random.uniform(300, 1000), 2),
                            'pm_limit_lbs': round(random.uniform(500, 1500), 2),
                            'voc_limit_lbs': round(random.uniform(800, 2000), 2)
                        },
                        'compliance_status': random.choice(['Compliant', 'Non-Compliant', 'Under Review']),
                        'exceedances': random.randint(0, 3),
                        'corrective_actions': fake.sentence() if random.random() > 0.7 else None
                    },
                    'water_quality_compliance': {
                        'discharge_monitoring': {
                            'bod_mg_per_l': round(random.uniform(5, 30), 2),
                            'tss_mg_per_l': round(random.uniform(10, 40), 2),
                            'ph_value': round(random.uniform(6.5, 8.5), 2),
                            'oil_grease_mg_per_l': round(random.uniform(1, 15), 2),
                            'heavy_metals_mg_per_l': round(random.uniform(0.01, 1.0), 3)
                        },
                        'discharge_limits': {
                            'bod_limit_mg_per_l': 30,
                            'tss_limit_mg_per_l': 50,
                            'ph_range': '6.0-9.0',
                            'oil_grease_limit_mg_per_l': 15,
                            'heavy_metals_limit_mg_per_l': 1.0
                        },
                        'compliance_status': random.choice(['Compliant', 'Non-Compliant', 'Conditional']),
                        'sampling_frequency': 'Weekly',
                        'lab_certification': f'CERT_{random.randint(1000, 9999)}'
                    },
                    'waste_management_compliance': {
                        'hazardous_waste': {
                            'generated_lbs': round(random.uniform(100, 5000), 2),
                            'stored_lbs': round(random.uniform(50, 2000), 2),
                            'disposed_lbs': round(random.uniform(80, 4500), 2),
                            'recycled_lbs': round(random.uniform(20, 1000), 2),
                            'manifest_count': random.randint(5, 50)
                        },
                        'non_hazardous_waste': {
                            'generated_tons': round(random.uniform(10, 200), 2),
                            'recycled_tons': round(random.uniform(5, 150), 2),
                            'landfilled_tons': round(random.uniform(2, 50), 2),
                            'composted_tons': round(random.uniform(1, 30), 2)
                        },
                        'compliance_status': random.choice(['Compliant', 'Non-Compliant']),
                        'storage_compliance': random.choice(['Compliant', 'Deficient']),
                        'training_current': random.choice([True, False])
                    },
                    'noise_compliance': {
                        'measurement_locations': random.randint(5, 15),
                        'max_noise_level_db': round(random.uniform(65, 85), 1),
                        'avg_noise_level_db': round(random.uniform(55, 75), 1),
                        'noise_limit_db': random.choice([70, 75, 80, 85]),
                        'compliance_status': random.choice(['Compliant', 'Non-Compliant']),
                        'complaint_count': random.randint(0, 5),
                        'mitigation_measures': random.choice([
                            ['Sound Barriers', 'Equipment Enclosures'],
                            ['Operational Controls', 'Maintenance Programs'],
                            ['None Required']
                        ])
                    },
                    'chemical_management': {
                        'chemical_inventory_count': random.randint(50, 500),
                        'sds_sheets_current': random.choice([True, False]),
                        'tier_ii_reporting_complete': random.choice([True, False]),
                        'spill_incidents': random.randint(0, 3),
                        'training_compliance_percent': round(random.uniform(85, 100), 1),
                        'storage_compliance_rating': random.choice(['Excellent', 'Good', 'Needs Improvement'])
                    },
                    'energy_compliance': {
                        'energy_audit_current': random.choice([True, False]),
                        'efficiency_standards_met': random.choice([True, False]),
                        'renewable_energy_percent': round(random.uniform(10, 30), 2),
                        'energy_reduction_target_percent': round(random.uniform(5, 20), 2),
                        'actual_reduction_percent': round(random.uniform(0, 25), 2),
                        'reporting_compliance': random.choice(['Current', 'Overdue'])
                    },
                    'compliance_costs': {
                        'monitoring_costs_usd': round(random.uniform(5000, 50000), 2),
                        'permit_fees_usd': round(random.uniform(2000, 20000), 2),
                        'consultant_fees_usd': round(random.uniform(10000, 100000), 2),
                        'remediation_costs_usd': round(random.uniform(0, 500000), 2),
                        'penalty_costs_usd': round(random.uniform(0, 100000), 2) if random.random() > 0.8 else 0,
                        'total_compliance_costs_usd': round(random.uniform(20000, 500000), 2)
                    },
                    'risk_assessment': {
                        'overall_compliance_risk': random.choice(['Low', 'Medium', 'High']),
                        'priority_issues': random.choice([
                            ['Air Emissions Monitoring'],
                            ['Waste Storage Capacity'],
                            ['Water Discharge Quality'],
                            ['Chemical Inventory Management'],
                            ['None Identified']
                        ]),
                        'next_audit_date': fake.date_time_between(start_date='now', end_date='+1y'),
                        'improvement_plan_status': random.choice(['Not Required', 'In Development', 'Under Implementation', 'Completed'])
                    },
                    'reporting_status': {
                        'quarterly_report_submitted': random.choice([True, False]),
                        'annual_report_due': fake.date_time_between(start_date='now', end_date='+6m'),
                        'agency_communications': random.randint(0, 10),
                        'public_notifications': random.randint(0, 5),
                        'stakeholder_meetings': random.randint(0, 3)
                    }
                }
                compliance_data.append(doc)
                
                if len(compliance_data) >= 100:
                    self.db.environmental_compliance_data.insert_many(compliance_data)
                    compliance_data = []
                    
        if compliance_data:
            self.db.environmental_compliance_data.insert_many(compliance_data)

    def _generate_alarm_description(self, alarm_type, equipment_type):
        """Generate alarm description based on type and equipment"""
        descriptions = {
            'Temperature': f'{equipment_type} temperature exceeded normal operating range',
            'Pressure': f'{equipment_type} pressure reading outside acceptable limits',
            'Vibration': f'Excessive vibration detected on {equipment_type}',
            'Flow': f'{equipment_type} flow rate below minimum threshold',
            'Power': f'{equipment_type} power consumption anomaly detected',
            'Communication': f'Communication failure with {equipment_type}',
            'Safety': f'Safety interlock triggered on {equipment_type}'
        }
        return descriptions.get(alarm_type, f'{alarm_type} alarm on {equipment_type}')

    def _get_alarm_unit(self, alarm_type):
        """Get appropriate unit for alarm type"""
        units = {
            'Temperature': '°C',
            'Pressure': 'bar',
            'Vibration': 'mm/s',
            'Flow': 'L/min',
            'Power': 'kW',
            'Communication': 'status',
            'Safety': 'status'
        }
        return units.get(alarm_type, 'units')

    def _generate_maintenance_description(self, maintenance_type, equipment_type):
        """Generate maintenance description based on type and equipment"""
        descriptions = {
            'Preventive': f'Scheduled preventive maintenance on {equipment_type}',
            'Corrective': f'Corrective maintenance to repair {equipment_type} fault',
            'Predictive': f'Predictive maintenance based on {equipment_type} condition monitoring',
            'Emergency': f'Emergency repair of critical {equipment_type} failure',
            'Overhaul': f'Major overhaul and refurbishment of {equipment_type}'
        }
        return descriptions.get(maintenance_type, f'{maintenance_type} maintenance on {equipment_type}')

    def _generate_environmental_measurements(self, monitoring_type):
        """Generate environmental measurements based on monitoring type"""
        if monitoring_type == 'Air Quality':
            return {
                'pm25_ug_per_m3': round(random.uniform(0, 100), 2),
                'pm10_ug_per_m3': round(random.uniform(0, 150), 2),
                'ozone_ppb': round(random.uniform(0, 200), 2),
                'no2_ppb': round(random.uniform(0, 100), 2),
                'so2_ppb': round(random.uniform(0, 50), 2),
                'co_ppm': round(random.uniform(0, 10), 2),
                'aqi': random.randint(0, 500)
            }
        elif monitoring_type == 'Water Quality':
            return {
                'ph': round(random.uniform(6.0, 9.0), 2),
                'dissolved_oxygen_mg_per_l': round(random.uniform(5, 15), 2),
                'turbidity_ntu': round(random.uniform(0.1, 10), 2),
                'conductivity_us_per_cm': round(random.uniform(200, 2000), 2),
                'temperature_c': round(random.uniform(10, 30), 2),
                'chlorine_mg_per_l': round(random.uniform(0.1, 2.0), 2)
            }
        elif monitoring_type == 'Soil':
            return {
                'ph': round(random.uniform(5.5, 8.5), 2),
                'organic_matter_percent': round(random.uniform(1, 8), 2),
                'nitrogen_mg_per_kg': round(random.uniform(10, 200), 2),
                'phosphorus_mg_per_kg': round(random.uniform(5, 100), 2),
                'heavy_metals_mg_per_kg': round(random.uniform(0.1, 50), 2),
                'moisture_percent': round(random.uniform(10, 40), 2)
            }
        elif monitoring_type == 'Noise':
            return {
                'sound_level_db': round(random.uniform(40, 100), 1),
                'frequency_hz': random.randint(20, 20000),
                'duration_minutes': round(random.uniform(1, 60), 2),
                'peak_level_db': round(random.uniform(50, 110), 1),
                'background_level_db': round(random.uniform(35, 60), 1)
            }
        elif monitoring_type == 'Radiation':
            return {
                'gamma_radiation_usv_per_h': round(random.uniform(0.05, 2.0), 3),
                'alpha_radiation_cpm': random.randint(0, 100),
                'beta_radiation_cpm': random.randint(0, 200),
                'neutron_radiation_cpm': random.randint(0, 50),
                'exposure_time_minutes': round(random.uniform(1, 60), 2)
            }
        else:  # Waste
            return {
                'waste_volume_m3': round(random.uniform(0.1, 100), 2),
                'hazardous_content_percent': round(random.uniform(0, 20), 2),
                'recyclable_content_percent': round(random.uniform(30, 80), 2),
                'moisture_content_percent': round(random.uniform(10, 60), 2),
                'contamination_level': random.choice(['Low', 'Medium', 'High'])
            }

    def _get_environmental_standards(self, monitoring_type):
        """Get applicable environmental standards for monitoring type"""
        standards = {
            'Air Quality': ['EPA NAAQS', 'WHO Air Quality Guidelines', 'State Implementation Plan'],
            'Water Quality': ['EPA Clean Water Act', 'Safe Drinking Water Act', 'State Water Quality Standards'],
            'Soil': ['EPA Soil Screening Levels', 'State Soil Cleanup Standards'],
            'Noise': ['EPA Noise Guidelines', 'OSHA Noise Standards', 'Local Noise Ordinances'],
            'Radiation': ['EPA Radiation Protection Standards', 'NRC Regulations', 'DOE Standards'],
            'Waste': ['EPA RCRA Standards', 'DOT Hazmat Regulations', 'State Waste Management Rules']
        }
        return standards.get(monitoring_type, ['General Environmental Standards'])

    def _get_event_subtype(self, event_type):
        """Get event subtype based on main event type"""
        subtypes = {
            'Earthquake': random.choice(['Tectonic', 'Volcanic', 'Induced']),
            'Flood': random.choice(['River Flooding', 'Flash Flood', 'Urban Flooding', 'Coastal Flooding']),
            'Storm': random.choice(['Thunderstorm', 'Hurricane', 'Tornado', 'Hailstorm']),
            'Drought': random.choice(['Meteorological', 'Agricultural', 'Hydrological']),
            'Heatwave': random.choice(['Dry Heat', 'Humid Heat', 'Extended Heat']),
            'Coldwave': random.choice(['Arctic Blast', 'Ice Storm', 'Blizzard']),
            'Wildfire': random.choice(['Forest Fire', 'Grass Fire', 'Urban Interface Fire']),
            'Tornado': random.choice(['EF0', 'EF1', 'EF2', 'EF3', 'EF4', 'EF5'])
        }
        return subtypes.get(event_type, 'General')

    def _get_intensity_scale(self, event_type):
        """Get appropriate intensity scale for event type"""
        scales = {
            'Earthquake': 'Richter Scale',
            'Flood': 'Flood Stage Scale',
            'Storm': 'Saffir-Simpson Scale',
            'Tornado': 'Enhanced Fujita Scale',
            'Wildfire': 'Fire Danger Rating',
            'Drought': 'Palmer Drought Severity Index',
            'Heatwave': 'Heat Index',
            'Coldwave': 'Wind Chill Index'
        }
        return scales.get(event_type, 'Custom Scale')

    def _generate_system_event_description(self, event_type, system_type):
        """Generate system event description"""
        descriptions = {
            'Startup': f'{system_type} system startup initiated',
            'Shutdown': f'{system_type} system shutdown completed',
            'Fault': f'{system_type} system fault detected',
            'Maintenance': f'{system_type} system maintenance mode activated',
            'Alarm': f'{system_type} system alarm condition',
            'Configuration Change': f'{system_type} system configuration updated'
        }
        return descriptions.get(event_type, f'{event_type} event on {system_type}')

    def close(self):
        """Close MongoDB connection"""
        if self.client:
            self.client.close()
            print("🔒 MongoDB connection closed")

def main():
    """Main function to run the complete MongoDB IoT ontology data generation"""
    
    print("=" * 120)
    print("🌐 MONGODB COMPLETE IOT & ENVIRONMENTAL ONTOLOGY DATA GENERATOR 🌐")
    print("=" * 120)
    print("📊 Generating all 50+ IoT & Environmental Ontologies")
    print("🏭 Scale: $50B Production Factory - IoT & Environmental Layer")
    print("📈 Data Volume:")
    print(f"   • Sensor Readings: {IOT_SCALE_FACTORS['sensors_count']:,} sensors × {IOT_SCALE_FACTORS['data_collection_days']} days")
    print(f"   • Device Diagnostics: {IOT_SCALE_FACTORS['devices_count']:,} devices")
    print(f"   • Weather Stations: {IOT_SCALE_FACTORS['weather_stations']:,}")
    print(f"   • Air Quality Stations: {IOT_SCALE_FACTORS['air_quality_stations']:,}")
    print(f"   • HVAC Systems: {IOT_SCALE_FACTORS['hvac_systems']:,}")
    print(f"   • Geographic Locations: {IOT_SCALE_FACTORS['geographic_locations']:,}")
    print("   • Estimated Total Documents: 50M+")
    print("=" * 120)
    
    # Create generator instance
    generator = MongoDBCompleteOntology()
    
    try:
        # Connect to database
        generator.connect()
        
        # Create collections and indexes
        generator.create_collections_and_indexes()
        
        # Populate all data
        generator.populate_all_data()
        
        print("\n" + "=" * 120)
        print("🎉 MONGODB IOT ONTOLOGY DATA GENERATION COMPLETED SUCCESSFULLY! 🎉")
        print("=" * 120)
        print("✅ All 50+ MongoDB IoT collections created and populated")
        print("✅ Time-series sensor and device data generated")
        print("✅ Environmental monitoring systems populated")
        print("✅ Weather and air quality data streams created")
        print("✅ Geographic and climate master data established")
        print("✅ HVAC and building automation systems populated")
        print("✅ Proper indexes created for time-series queries")
        print("✅ TTL indexes set for automatic data retention")
        print("✅ Ready for real-time IoT analytics and monitoring")
        print("=" * 120)
        
        # Display summary statistics
        collections = generator.db.list_collection_names()
        print(f"\n📊 MONGODB DATA SUMMARY:")
        print("=" * 100)
        
        total_documents = 0
        for collection_name in sorted(collections):
            count = generator.db[collection_name].count_documents({})
            total_documents += count
            print(f"📄 {collection_name}: {count:,} documents")
            
        print("=" * 100)
        print(f"📊 Total Documents: {total_documents:,}")
        print(f"💾 Database Size: ~{total_documents * 0.5 / 1000000:.1f} GB (estimated)")
        print("=" * 100)
        
    except Exception as e:
        print(f"\n❌ Error during MongoDB data generation: {e}")
        import traceback
        traceback.print_exc()
        
    finally:
        generator.close()



# def main():
#     """Main function to run the complete PostgreSQL ontology data generation"""
    
#     print("=" * 120)
#     print("🏭 POSTGRESQL COMPLETE MANUFACTURING ONTOLOGY DATA GENERATOR 🏭")
#     print("=" * 120)
#     print("📊 Generating all 86 Master Data & Organizational Ontologies")
#     print("🏢 Scale: $50B Production Factory")
#     print("📈 Data Volume:")
#     print(f"   • Materials: {SCALE_FACTORS['materials']:,}")
#     print(f"   • Vendors: {SCALE_FACTORS['vendors']:,}")
#     print(f"   • Customers: {SCALE_FACTORS['customers']:,}")
#     print(f"   • Employees: {SCALE_FACTORS['employees']:,}")
#     print(f"   • Components: {SCALE_FACTORS['components']:,}")
#     print(f"   • Transactions: {sum([SCALE_FACTORS['purchase_orders'], SCALE_FACTORS['sales_orders'], SCALE_FACTORS['invoices']]):,}")
#     print("=" * 120)
    
#     # Create generator instance
#     generator = PostgreSQLCompleteOntology()
    
#     try:
#         # Connect to database
#         generator.connect()
        
#         # Create all tables
#         generator.create_all_tables()
        
#         # Populate all data
#         generator.populate_all_data()
        
#         print("\n" + "=" * 120)
#         print("🎉 POSTGRESQL ONTOLOGY DATA GENERATION COMPLETED SUCCESSFULLY! 🎉")
#         print("=" * 120)
#         print("✅ All 86 PostgreSQL ontologies created and populated")
#         print("✅ Proper hierarchical relationships maintained")
#         print("✅ Referential integrity preserved")
#         print("✅ Enterprise-scale data generated")
#         print("✅ Ready for integration with MySQL and MongoDB components")
#         print("=" * 120)
        
#     except Exception as e:
#         print(f"\n❌ Error during data generation: {e}")
#         import traceback
#         traceback.print_exc()
        
#     finally:
#         generator.close()



# def main():
#     """Main function to run the complete MySQL operational ontology data generation"""
    
#     print("=" * 120)
#     print("⚙️  MYSQL COMPLETE OPERATIONAL ONTOLOGY DATA GENERATOR ⚙️")
#     print("=" * 120)
#     print("📊 Generating all 50 Operational & Transactional Ontologies")
#     print("🏭 Scale: $50B Production Factory - Operational Technology Layer")
#     print("📈 Data Volume:")
#     print(f"   • Production Machines: {SCALE_FACTORS['production_machines']:,}")
#     print(f"   • Sensors: {SCALE_FACTORS['sensors']:,}")
#     print(f"   • Tools: {SCALE_FACTORS['tools']:,}")
#     print(f"   • Work Orders: {SCALE_FACTORS['work_orders']:,}")
#     print(f"   • Quality Inspections: {SCALE_FACTORS['quality_inspections']:,}")
#     print(f"   • Maintenance Orders: {SCALE_FACTORS['maintenance_orders']:,}")
#     print(f"   • Production Lines: {SCALE_FACTORS['production_lines']:,}")
#     print("=" * 120)
    
#     # Create generator instance
#     generator = MySQLCompleteOntology()
    
#     try:
#         # Connect to database
#         generator.connect()
        
#         # Create all tables
#         generator.create_all_tables()
        
#         # Populate all data
#         generator.populate_all_data()
        
#         print("\n" + "=" * 120)
#         print("🎉 MYSQL OPERATIONAL ONTOLOGY DATA GENERATION COMPLETED SUCCESSFULLY! 🎉")
#         print("=" * 120)
#         print("✅ All 50 MySQL operational ontologies created and populated")
#         print("✅ Equipment hierarchy with production line relationships")
#         print("✅ Work order management with operations tracking")
#         print("✅ Quality inspection system with test results")
#         print("✅ Maintenance management with task breakdown")
#         print("✅ Production performance monitoring")
#         print("✅ Process control and sensor integration")
#         print("✅ Energy consumption and material tracking")
#         print("✅ Operational excellence metrics")
#         print("✅ Ready for integration with PostgreSQL master data")
#         print("=" * 120)
        
#         # Display summary statistics
#         cursor = generator.conn.cursor()
        
#         print("\n📊 OPERATIONAL DATA SUMMARY:")
#         print("=" * 100)
        
#         # Equipment counts
#         cursor.execute("SELECT COUNT(*) FROM production_machines")
#         machine_count = cursor.fetchone()[0]
#         print(f"🏭 Production Machines: {machine_count:,}")
        
#         cursor.execute("SELECT COUNT(*) FROM sensors")
#         sensor_count = cursor.fetchone()[0]
#         print(f"📡 Sensors: {sensor_count:,}")
        
#         cursor.execute("SELECT COUNT(*) FROM production_lines")
#         line_count = cursor.fetchone()[0]
#         print(f"🔧 Production Lines: {line_count:,}")
        
#         # Transactional counts
#         cursor.execute("SELECT COUNT(*) FROM work_order_header")
#         wo_count = cursor.fetchone()[0]
#         print(f"📋 Work Orders: {wo_count:,}")
        
#         cursor.execute("SELECT COUNT(*) FROM work_order_operations")
#         op_count = cursor.fetchone()[0]
#         print(f"⚙️  Work Order Operations: {op_count:,}")
        
#         cursor.execute("SELECT COUNT(*) FROM quality_inspection_header")
#         qi_count = cursor.fetchone()[0]
#         print(f"🔍 Quality Inspections: {qi_count:,}")
        
#         cursor.execute("SELECT COUNT(*) FROM quality_inspection_results")
#         qr_count = cursor.fetchone()[0]
#         print(f"📊 Quality Test Results: {qr_count:,}")
        
#         # Equipment status distribution
#         cursor.execute("""
#             SELECT status, COUNT(*) 
#             FROM production_machines 
#             GROUP BY status
#         """)
#         print(f"\n🏭 Equipment Status Distribution:")
#         for status, count in cursor.fetchall():
#             print(f"   • {status}: {count:,}")
        
#         # Work order status distribution
#         cursor.execute("""
#             SELECT work_order_status, COUNT(*) 
#             FROM work_order_header 
#             GROUP BY work_order_status
#         """)
#         print(f"\n📋 Work Order Status Distribution:")
#         for status, count in cursor.fetchall():
#             print(f"   • {status}: {count:,}")
        
#         print("=" * 100)
        
#     except Exception as e:
#         print(f"\n❌ Error during MySQL data generation: {e}")
#         import traceback
#         traceback.print_exc()
        
#     finally:
#         generator.close()

if __name__ == "__main__":
    main()