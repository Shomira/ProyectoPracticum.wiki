# Creación del Esquema de Datos y Carga de Datos 
A continuación se explicará a detalle cada uno de los bloques de código utilizados para realiza el Análisis Exploratorio de Datos realizado en "DataBriks", y como pre-requisito se necesita haber subido los archivos CSV con los datos (Serán presentados en el mismo orden que en el código)

Respecto a los archivos CSV, el general fue provisto por el docente, extraído de [INEC](https://www.ecuadorencifras.gob.ec/institucional/home/); el de provincias fue extraído de  [Provincias](http://www.ecuadorlegalonline.com/consultas/registro-civil/codigos-provincia-cedula-identidad/); y el de cantones de [Cantones](https://www.sri.gob.ec/DocumentosAlfrescoPortlet/descargar/a7ce61fa-d8e6-4b77-8999-b99b617780a2/Anexos+y+Tablas+para+entrega+Catastros+GADS.xlsx)
### Esquema de definición de datos 
Para la construcción de nuestro DataFrame del CSV general, es necesario crear su estructura, para asegurar la consistencia de los datos que cargaremos con el tipo de dato que esperamos para trabajar, y de esta forma detectar inconsistencias desde el inicio.

Para esto definiremos un valor llamado ```myDataSchem```, en el cual almacenaremos nuestro esquema; a  este lo definiremos mediante una clase llamada ```StructType```, que nos permite construir una estructura deseada; a esta le asignaremos como parámetro un objeto de tipo ```Array``` que contendrá campos ```StructField()``` con el nombre que le asignaremos a cada columna de nuestros dataset (permitiéndonos luego acceder a este dato mediante su nombre) y el tipo de dato que éste deberá contener. Para una mejor comprensión, se lo puede comparar con el objeto ```Case Class``` de Scala

```scala
val myDataSchem = StructType(
  Array(
    StructField("id", DecimalType(26, 0), true),
    StructField("anio", IntegerType, true),
    StructField("mes", IntegerType, true),
    StructField("provincia", IntegerType, true),
    StructField("canton", IntegerType, true),
    StructField("area", StringType, true),
    StructField("genero", StringType, true),
    StructField("edad", IntegerType, true),
    StructField("estado_civil", StringType, true),
    StructField("nivel_de_instruccion", StringType, true),
    StructField("etnia", StringType, true),
    StructField("ingreso_laboral", IntegerType, true),
    StructField("condicion_actividad", StringType, true),
    StructField("sectorizacion", StringType, true),
    StructField("grupo_ocupacion", StringType, true),
    StructField("rama_actividad", StringType, true),
    StructField("factor_expansion", DoubleType, true)
  )
);
```
### Carga de datos (Data General)
Empezaremos definiendo un valor ("data") en el que se almacenara el DataFrame con todos los datos generales. Para esto haremos uso de algunos métodos propios de Spark. 

Primero usamos el comando ```spark.read``` que nos permitirá leer el archivo que deseamos cargar; luego estableceremos las configuraciones de lectura mediante el método ```option()```, en el cual pondremos como parámetro dichas configuraciones, como el delimitador que posee nuestro archivo y la restricción de que posee encabezado (esto para que no cargue la primera fila como elemento de nuestro DataFrame); por ultimo, usamos el método ```csv()```, pues es el tipo de archivo que utilizamos, y le mandamos como parámetro la dirección en DataBriks en la que se encuentra.
```scala
val data = spark
    .read
    .schema(myDataSchem)
    .option("delimiter", "\t")
    .option("header","true")
    .csv("/FileStore/tables/Datos_ENEMDU_PEA_v2.csv")
```
### Carga de datos (Provincias)
Se realiza el mismo proceso que en el apartado anterior, pero con unas ligeras diferencias. Al ser distintos CSV, el que contiene las provincias posee otro delimitador, que es el ";"; y además, al ser pocos nuestros datos, no nos daremos el trabajo de crear un esquema para ellos, en su lugar simplemente usaremos un ```option()``` y le pasaremos como parámetro "inferSchema" y "true", lo que hará al gestor inferir los tipos de datos según crea conveniente (este proceso solo es recomendable cuando se confía en que los datos no tendrán ningún error o que haya la necesidad de definir un tipo de dato especial). A estos datos se los almacena en un diferente valor.
```scala
val dataProv = spark
    .read
    .option("delimiter", ";")
    .option("header","true")
    .option("inferSchema", "true")
    .csv("/FileStore/tables/TABLAPROVINCIAS.csv")
```
### Carga de Datos(Cantones)
Se realiza un proceso igual que en el apartado anterior, con la unica diferencia que el delimitador del CSV a cargar es ",", en todo lo demás se realizan las mismas sentencias y se lo almacena en un valor diferente.
```scala
val dataCant = spark
    .read
    .option("delimiter", ",")
    .option("header","true")
    .option("inferSchema", "true")
    .csv("/FileStore/tables/Cantones.csv")
```
### Construcción de nuestro DataFrame Final
Para este proceso haremos uso de una función muy útil que es ```join()```. Esta función nos permite  unir columnas de 2 DataFrames mientras tengan una columna en común, claramente estos se unirán en un nuevo DataFrame que debemos definir. 