#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Resolves the Unity Catalog Spark connector and Delta from Maven into the Ivy cache and
writes the resolved jar list, so that later runs in a private network namespace need no
network. Usage: resolve_jars.py <output file>"""

import sys

from pyspark.sql import SparkSession

PACKAGES = ",".join([
    "io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0",
    "io.delta:delta-spark_4.3_2.13:4.5.0",
])

spark = (SparkSession.builder.appName("resolve-uc-jars")
         .config("spark.jars.packages", PACKAGES).getOrCreate())
jars = spark.sparkContext.getConf().get("spark.jars", "")
with open(sys.argv[1], "w") as f:
    f.write(jars + "\n")
print("spark", spark.version, "jars", len([j for j in jars.split(",") if j]))
spark.stop()
