from pyspark import SparkContext
sc = SparkContext("local","assignment16")

# read csv
read = sc.textFile("employee.csv")
header = read.first()

data = read.filter(lambda x: x != header)
records = data.map(lambda x: x.split(","))

#sort employee by salary descending 
sorted_emp = records.sortBy(lambda x: float(x[3]), ascending=False)

print("\nemployee sorted by salary:\n")
for row in sorted_emp.collect():
    print(row)
# Department wise salary total
dept_salary = records.map(
    lambda x: (x[2], int(x[3]))
).reduceByKey(
    lambda a, b: a + b
)

print("\nDepartment Wise Salary Total:\n")

for row in dept_salary.collect():
    print(row)

# Top 3 highest paid employees
top3 = sorted_emp.take(3)

print("\nTop 3 Highest Paid Employees:\n")

for row in top3:
    print(row)

# Save output
with open("output.txt", "w") as f:

    f.write("Department Wise Salary Totals\n")

    for row in dept_salary.collect():
        f.write(str(row) + "\n")

    f.write("\nTop 3 Highest Paid Employees\n")

    for row in top3:
        f.write(str(row) + "\n")

sc.stop()
