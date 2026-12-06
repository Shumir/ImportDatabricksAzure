# Databricks notebook source
# MAGIC %sql
# MAGIC -- Customers Table
# MAGIC CREATE TABLE customers (
# MAGIC     customer_id INT PRIMARY KEY,
# MAGIC     first_name VARCHAR(50),
# MAGIC     last_name VARCHAR(50),
# MAGIC     email VARCHAR(100),
# MAGIC     created_at TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC -- Products Table
# MAGIC CREATE TABLE products (
# MAGIC     product_id INT PRIMARY KEY,
# MAGIC     product_name VARCHAR(100),
# MAGIC     category VARCHAR(50),
# MAGIC     price DECIMAL(10,2),
# MAGIC     stock_quantity INT
# MAGIC );
# MAGIC
# MAGIC -- Orders Table
# MAGIC CREATE TABLE orders (
# MAGIC     order_id INT PRIMARY KEY,
# MAGIC     customer_id INT,
# MAGIC     order_date TIMESTAMP,
# MAGIC     total_amount DECIMAL(10,2),
# MAGIC     FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
# MAGIC );
# MAGIC
# MAGIC -- Order Details Table
# MAGIC CREATE TABLE order_details (
# MAGIC     order_detail_id INT PRIMARY KEY,
# MAGIC     order_id INT,
# MAGIC     product_id INT,
# MAGIC     quantity INT,
# MAGIC     unit_price DECIMAL(10,2),
# MAGIC     FOREIGN KEY (order_id) REFERENCES orders(order_id),
# MAGIC     FOREIGN KEY (product_id) REFERENCES products(product_id)
# MAGIC );
# MAGIC