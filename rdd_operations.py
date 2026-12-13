from pyspark import SparkContext

# Initialize SparkContext
sc = SparkContext("local", "PySparkRDDOperations")

'''Spark Transformations and Actions in PySpark

1. Introduction to PySpark RDDs

• What is PySpark?

  PySpark is the Python API for Apache Spark, an open-source distributed computing system.

• What is an RDD?

  Resilient Distributed Dataset (RDD) is the fundamental data structure of Spark. It is an immutable distributed collection of objects that can be processed in parallel.

2. Transformations in PySpark

Transformations are operations on RDDs that return a new RDD. They are lazy, meaning they do not compute their results immediately but only when an action requires it.

Common RDD Transformations:'''

# 1. map(func)

'''Description: Applies a function to each element of the RDD and returns a new RDD.'''

rdd = sc.parallelize([1, 2, 3, 4])
rdd_squared = rdd.map(lambda x: x ** 2)
print(rdd_squared.collect())

# 2. flatMap(func)

'''Description:
Similar to map(), but each input element can be transformed into zero, one, or multiple output elements. 
The resulting lists are flattened into a single RDD.'''

rdd = sc.parallelize(["Hello World", "PySpark RDD Operations"])
rdd_flat_mapped = rdd.flatMap(lambda x: x.split(" "))
print(rdd_flat_mapped.collect())

# 3. filter(func)

'''Description:
Returns a new RDD containing only the elements that satisfy a given condition (predicate).'''

rdd = sc.parallelize([1, 2, 3, 4, 5])
rdd_filter = rdd.filter(lambda x: x % 2 == 0)
print(rdd_filter.collect())

# 4. distinct()

'''Description:
Returns a new RDD containing only unique (distinct) elements by removing duplicate values.'''

rdd = sc.parallelize([1, 2, 2, 3, 3, 4])
rdd_distinct = rdd.distinct()
print(rdd_distinct.collect())

# 5. union(other)

'''Description:
Returns a new RDD containing all elements from both RDDs. 
Duplicate values are not removed.'''

rdd1 = sc.parallelize([1, 2, 3])
rdd2 = sc.parallelize([3, 4, 5])

rdd_union = rdd1.union(rdd2)
print(rdd_union.collect())

# 6. intersection(other)

'''Description:
Returns a new RDD containing only the elements that are present in both RDDs.'''

rdd1 = sc.parallelize([1, 2, 3])
rdd2 = sc.parallelize([2, 3, 4])

rdd_intersection = rdd1.intersection(rdd2)
print(rdd_intersection.collect())

# 7. subtract(other)

'''Description:
Returns a new RDD containing elements that are present in the source RDD but not in the other RDD.'''

rdd1 = sc.parallelize([1, 2, 3])
rdd2 = sc.parallelize([2, 3, 4])

rdd_subtract = rdd1.subtract(rdd2)
print(rdd_subtract.collect())

# 8. cartesian(other)

'''Description:
Returns the Cartesian product of two RDDs, generating all possible pairs of elements from both RDDs.'''

rdd1 = sc.parallelize([1, 2])
rdd2 = sc.parallelize([3, 4])

rdd_cartesian = rdd1.cartesian(rdd2)
print(rdd_cartesian.collect()) # [(1, 3), (1, 4), (2, 3), (2, 4)]

# 9. groupByKey()

'''Description:
When called on a dataset of (key, value) pairs, returns a dataset of (key, Iterable<values>) pairs.'''

rdd = sc.parallelize([("a", 1), ("b", 2), ("a", 3)])

rdd_grouped = rdd.groupByKey().mapValues(list)
print(rdd_grouped.collect()) # [('a', [1, 3]), ('b', [2])]

# 10. reduceByKey(func)

'''Description:
When called on a dataset of (key, value) pairs, returns a dataset of (key, value) pairs where the values for each key are aggregated using the given reduce function.'''

rdd = sc.parallelize([("a", 1), ("b", 2), ("a", 3)])

rdd_reduced = rdd.reduceByKey(lambda a, b: a + b)
print(rdd_reduced.collect()) # [('a', 4), ('b', 2)]

# 11. sortByKey(ascending=True)

'''Description:
When called on a dataset of (key, value) pairs, returns a dataset sorted by keys.'''

rdd = sc.parallelize([("b", 2), ("a", 1), ("c", 3)])

rdd_sorted = rdd.sortByKey()
print(rdd_sorted.collect())

# 12. join(other)

'''Description:
When called on a dataset of (key, value) pairs, returns a dataset of (key, (value1, value2)) pairs with all matching values for each key.'''

rdd1 = sc.parallelize([("a", 1), ("b", 2)])
rdd2 = sc.parallelize([("a", 3), ("b", 4)])

rdd_join = rdd1.join(rdd2)
print(rdd_join.collect()) # [('b', (2, 4)), ('a', (1, 3))]

'''3. Actions in PySpark

Actions are operations that trigger the execution of RDD transformations and return a result to the driver program or write it to storage.

Common RDD Actions:'''

# 1. collect()

'''Description:
Returns all the elements of the RDD as a list to the driver program.'''

rdd = sc.parallelize([1, 2, 3, 4])

print(rdd.collect())

# 2. count()

'''Description:
Returns the total number of elements in the RDD.'''

rdd = sc.parallelize([1, 2, 3, 4])

print(rdd.count())

# 3. first()

'''Description:
Returns the first element of the RDD.'''

rdd = sc.parallelize([1, 2, 3, 4])

print(rdd.first()) # 1

# 4. take(n)

'''Description:
Returns the first n elements of the RDD as a list.'''

rdd = sc.parallelize([1, 2, 3, 4])

print(rdd.take(2)) # [1, 2]

# 5. reduce(func)

'''Description:
Aggregates the elements of the RDD using the specified function and returns a single result.'''

rdd = sc.parallelize([1, 2, 3, 4])

result = rdd.reduce(lambda a, b: a + b)
print(result) # 10

# 6. countByKey()

'''Description:
When called on a dataset of (key, value) pairs, returns the count of values associated with each key.'''

rdd = sc.parallelize([("a", 1), ("b", 2), ("a", 3)])

print(rdd.countByKey()) # {'a': 2, 'b': 1}

# 7. saveAsTextFile(path)

'''Description:
Saves the elements of the RDD as text files in the specified directory.'''

rdd = sc.parallelize([1, 2, 3, 4])

rdd.saveAsTextFile(r"D:\Hamza\PREPZEE - AWS DE\PySpark_RDD_Operations\output")

# 8. foreach(func)

'''Description:
Applies a function to each element of the RDD without returning a new RDD.
The function is executed on the worker nodes.'''

rdd = sc.parallelize([1, 2, 3, 4])

rdd.foreach(lambda x: print(x))