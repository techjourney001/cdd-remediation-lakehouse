# Databricks notebook source
# MAGIC %md
# MAGIC # CDD Remediation – 03 Entity links (a simplified entity-resolution view)
# MAGIC Entity resolution groups records into real-world entities and builds networks between them.
# MAGIC This notebook does a simplified version:
# MAGIC - **Shared address:** different customers registered at the same standardised address
# MAGIC - **Owner is also a customer:** a company's beneficial owner whose name matches an individual customer
# MAGIC
# MAGIC Output: `gold_entity_links` (edges) and `gold_network_summary` (how connected each customer is).
# MAGIC In a real project, name matching would use fuzzy matching plus date of birth, not exact names.

# COMMAND ----------

from pyspark.sql import functions as F
spark.sql("USE workspace.cdd")
cust = spark.table("silver_customers").filter(~F.col("is_duplicate"))

a = cust.select(F.col("customer_id").alias("from_id"), "address_key")
b = cust.select(F.col("customer_id").alias("to_id"), "address_key")
shared_addr = (a.join(b, "address_key").filter("from_id < to_id")
               .withColumn("link_type", F.lit("shared_address")).withColumnRenamed("address_key", "evidence"))

ind = cust.filter("customer_type = 'Individual'").select(F.col("customer_id").alias("to_id"), F.upper("name").alias("nm"))
own = (spark.table("silver_beneficial_owners")
       .select(F.col("customer_id").alias("from_id"), F.upper("owner_name").alias("nm")))
owner_links = (own.join(ind, "nm").withColumn("link_type", F.lit("owner_is_customer"))
               .withColumnRenamed("nm", "evidence"))

links = shared_addr.select("from_id", "to_id", "link_type", "evidence") \
          .unionByName(owner_links.select("from_id", "to_id", "link_type", "evidence"))
links.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold_entity_links")
display(links.groupBy("link_type").count())

# COMMAND ----------

ends = links.select(F.col("from_id").alias("customer_id"), "link_type") \
            .unionByName(links.select(F.col("to_id").alias("customer_id"), "link_type"))
net = ends.groupBy("customer_id").agg(F.count("*").alias("link_count"),
                                      F.collect_set("link_type").alias("link_types"))
net = net.withColumn("link_types", F.concat_ws(", ", "link_types"))
net.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold_network_summary")
display(net.orderBy(F.desc("link_count")).limit(20))

# COMMAND ----------

# MAGIC %md ## Network picture
# MAGIC The 15 most-connected customers and everyone linked to them.
# MAGIC **Blue** = individual, **red** = company. **Green** line = shared address, **orange** line = owner is also a customer.
# MAGIC Installing `networkx` restarts Python, so the next cell re-imports what it needs.

# COMMAND ----------

# MAGIC %pip install networkx --quiet

# COMMAND ----------

import networkx as nx
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from pyspark.sql import functions as F

spark.sql("USE workspace.cdd")
TOP_N = 15

top_ids = [r.customer_id for r in spark.table("gold_network_summary")
           .orderBy(F.desc("link_count"), "customer_id").limit(TOP_N).collect()]
edges = (spark.table("gold_entity_links")
         .filter(F.col("from_id").isin(top_ids) | F.col("to_id").isin(top_ids))
         .select("from_id", "to_id", "link_type").toPandas())
types = dict(spark.table("silver_customers").select("customer_id", "customer_type").toPandas().values)

G = nx.Graph()
for row in edges.itertuples():
    G.add_edge(row.from_id, row.to_id, link_type=row.link_type)

node_colors = ["#C0504D" if types.get(n) == "Company" else "#4F81BD" for n in G.nodes]
node_sizes = [420 if n in top_ids else 140 for n in G.nodes]
edge_colors = ["#F79646" if d["link_type"] == "owner_is_customer" else "#9BBB59" for _, _, d in G.edges(data=True)]

fig, ax = plt.subplots(figsize=(13, 9))
pos = nx.spring_layout(G, seed=42, k=0.6)
nx.draw_networkx_edges(G, pos, edge_color=edge_colors, width=1.4, ax=ax)
nx.draw_networkx_nodes(G, pos, node_color=node_colors, node_size=node_sizes, ax=ax)
nx.draw_networkx_labels(G, pos, labels={n: n for n in top_ids}, font_size=7, ax=ax)
ax.legend(handles=[
    Line2D([0], [0], marker="o", color="w", markerfacecolor="#4F81BD", markersize=10, label="Individual"),
    Line2D([0], [0], marker="o", color="w", markerfacecolor="#C0504D", markersize=10, label="Company"),
    Line2D([0], [0], color="#9BBB59", lw=2, label="Shared address"),
    Line2D([0], [0], color="#F79646", lw=2, label="Owner is also a customer"),
], loc="lower left", frameon=False)
ax.set_title(f"Entity network: top {TOP_N} most-connected customers ({G.number_of_nodes()} customers, {G.number_of_edges()} links)")
ax.axis("off")
plt.tight_layout()
plt.savefig("/Volumes/workspace/cdd/raw/entity_network.png", dpi=150)   # saved for the GitHub README
plt.show()
