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

# MAGIC %pip install networkx --quiet

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))          # the tested code in src/cdd

import matplotlib.pyplot as plt
import networkx as nx
from matplotlib.lines import Line2D
from pyspark.sql import functions as F

from cdd import transforms

# The job passes these in (databricks.yml): dev writes to cdd_dev, prod to cdd
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "cdd_dev")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
spark.sql(f"USE {CATALOG}.{SCHEMA}")


def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)

# COMMAND ----------

unique = transforms.unique_customers(spark.table("silver_customers"))
save(transforms.entity_links(unique, spark.table("silver_beneficial_owners")), "gold_entity_links")
display(spark.table("gold_entity_links").groupBy("link_type").count())

# COMMAND ----------

save(transforms.network_summary(spark.table("gold_entity_links")), "gold_network_summary")
display(spark.table("gold_network_summary").orderBy(F.desc("link_count")).limit(20))

# COMMAND ----------

# MAGIC %md ## Network picture
# MAGIC The 15 most-connected customers and everyone linked to them.
# MAGIC **Blue** = individual, **red** = company. **Green** line = shared address, **orange** line = owner is also a customer.

# COMMAND ----------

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
plt.savefig(f"/Volumes/{CATALOG}/{SCHEMA}/raw/entity_network.png", dpi=150)   # saved for the GitHub README
plt.show()
