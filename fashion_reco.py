from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_DIR = "Data"

STYLES_SCHEMA = (
    "id INT, gender STRING, masterCategory STRING, subCategory STRING, "
    "articleType STRING, baseColour STRING, season STRING, year INT, "
    "usage STRING, productDisplayName STRING"
)


def create_spark():
    spark = (SparkSession.builder
             .appName("FashionReco")
             .master("local[*]")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# Lecture donnees csv
def read_styles(spark, data_dir=DATA_DIR):
    return spark.read.csv(f"{data_dir}/styles.csv", header=True, schema=STYLES_SCHEMA)

# Lecture images et id 
def read_images(spark, data_dir=DATA_DIR):
    return (spark.read.format("binaryFile")
            .option("pathGlobFilter", "*.jpg")
            .load(f"{data_dir}/images")
            .withColumn("id", F.regexp_extract("path", r"(\d+)\.jpg$", 1).cast("int"))
            .select("id", "path", "content"))

# Join images et styles avec id 
def join_data(styles, images):
    return styles.join(images, "id", "inner")


if __name__ == "__main__":
    spark = create_spark()

    styles = read_styles(spark)
    images = read_images(spark)
    products = join_data(styles, images)

    print("\n=== Schéma du CSV ===")
    styles.printSchema()

    print("=== Aperçu des produits avec leur image ===")
    products.select("id", "articleType", "baseColour", "productDisplayName", "path").show(5, truncate=40)

    print(f"Produits dans le CSV   : {styles.count()}")
    print(f"Images lues            : {images.count()}")
    print(f"Produits avec image    : {products.count()}")

    print("\n=== Répartition par catégorie ===")
    products.groupBy("masterCategory").count().orderBy(F.desc("count")).show()

    spark.stop()