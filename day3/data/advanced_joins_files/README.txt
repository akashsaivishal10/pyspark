PySpark Advanced Joins - Practice Dataset

Files:
- orders.csv and customers.csv: composite-key joins (customer_id + region)
- employees.csv and employee_lookup.csv: joins with different column names (employee_id vs emp_id)
- employees.csv and departments.csv: AND/OR complex join conditions
- employees.csv and salary_grades.csv: non-equi salary range join
- orders.csv and address_history.csv: date range join using order_date between effective_from and effective_to

Important:
- CSV columns are intentionally designed for the six Module 1 assignments.
- Employees with salary 160000 and 50000 help test unmatched/boundary salary cases.
- Customer 5 has an order but no customer master record; customer 6 has no order.
- Convert date strings to date type before date-range joins for production-quality practice.
