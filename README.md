# TP1 - Fork-Join

## Datos personales

- ### Nombre: Matias Agustin Ferrero Cipolla
- ### Padrón: 109886
- ### Grupo: RayonDeLaCabeza
- ### Mail: mferreroc@fi.uba.ar


## Implementación del proyecto

### Lineas de compilación y ejecución

- Para correr los tests automatizados:
```
cargo test
```
- Para compilar:
```
cargo build
```
- Para ejecutar:
```
cargo run -- <nombre_del_archivo> <numero_de_threads>
```

### Funcionamiento

El proyecto consiste en una aplicación desarrollada en Rust que recibe un dataset de entrada en formato CSV, y paralelizando su lectura y procesamiento por medio del modelo Fork-Join, se le aplican ciertas transformaciones para calcular algunas estadísticas.

Como se tiene un gran volumen de datos y cada procesamiento es independiente línea a línea, es muy útil y necesario el uso del modelo Fork-Join para poder acelerar la ejecución total del programa.

### Dataset

El [dataset](https://www.kaggle.com/datasets/surajsooraj26/iot-23?resource=download) utilizado está basado en el dataset de IOT-23 y contiene capturas de tráfico en la red, donde se clasifica cada conexión como "benigna" o "maligna" (y en este último caso, de qué tipo).

Cada entrada del dataset es una conexión única que cuenta con múltiples datos para poder describirla, así como su clasificación. Las columnas del dataset son:
1.  ts: El timestamp de la conexión
2.  uid: Un ID único para la conexión
3.  id.orig_h: La dirección IP del host de origen
4.  id.orig_p: El puerto utilizado del host de origen
5.  id.resp_h: La dirección IP del host que responde
6.  id.resp_p: El puerto utilizado del host que responde
7.  proto: El protocolo utilizado en la capa de transporte
8.  service: El servicio utilizado en la comunicación
9.  duration: La duración de la conexión
10.  orig_bytes: Número de bytes enviados por el host de origen
11.  resp_bytes: Número de bytes enviados por el host que responde
12.  conn_state: Estado final de la conexión
13.  local_orig: Indica si el host de origen es local.
14.  local_resp: Indica si el host que responde es local.
15.  missed_bytes: Número de bytes perdidos
16.  history
17.  orig_pkts: Número de paquetes enviados por el host de origen
18.  orig_ip_bytes: Número de bytes enviados en capa de red (incluyendo headers) por el host de origen
19.  resp_pkts: Número de paquetes enviados por el host que responde
20.  resp_ip_bytes: Número de bytes enviados en capa de red (incluyendo headers) por el host que responde
21.  tunnel_parents label detailed-label: Es una clasificación compuesta de la conexión, indica si es encapsulada de alguna manera, si es benigna o maligna, y una clasificación mas detallada.

Al tener demasiadas columnas, solo se tuvieron en cuenta las siguientes para el proyecto:
- tunnel_parents label detailed-label: La columna más importante, se agrupa primero por grupo y todos los análisis siguientes se hacen sobre cada grupo
- service: Se busca el que más aparece
- duration: Se calcula el promedio
- orig_bytes: Se calcula el promedio
- resp_bytes: Se calcula el promedio
- missed_bytes: Se calcula el promedio
- orig_pkts: Se calcula el promedio
- orig_ip_bytes: Se calcula el promedio
- resp_pkts: Se calcula el promedio
- resp_ip_bytes: Se calcula el promedio

Inicialmente había pensado limpiar algunas columnas no utilizadas de los datasets, pero al aplicar las transformaciones en el proyecto podían simplemente ignorarse. Hacer la limpieza habría implicado que la ejecución tardara más tiempo innecesariamente así que descarté la idea, simplemente no uso algunas columnas del dataset.

Por otro lado, el dataset ya está dividido en múltiples archivos CSV, en donde cada archivo representa una captura de tráfico diferente. Y como el dataset en total tiene $+40GB$, para los fines prácticos solo se utilizó para correr el programa los datasets $18$ de $+7GB$.

Cabe destacar que el dataset $1$ está subido al repositorio en caso de querer probar el funcionamiento local (es el más liviano y rápido, pesa aproximadamente 60KB). El resto de los datasets son demasiado pesados así que **no** están subidos al repositorio, recomiendo descargarlos localmente en el link de Kaggle del dataset.

### Paralelización

Para procesar grandes volúmenes de datos con eficiencia y gestionar archivos que exceden la memoria disponible, el proyecto combina el modelo MapReduce utilizando el [crate de Rayon](https://crates.io/crates/rayon), con una división por chunks del archivo para cada thread.

#### Memoria

El enfoque inicial que no dividía el archivo en chunks demostró ser insuficiente para datasets muy grandes, ya que requería cargar todo el archivo en memoria, lo que provocaba que el sistema operativo terminara el proceso.

La estrategia actual evita completamente la carga completa del archivo en RAM mediante los siguientes pasos:

- División por chunks: El thread principal calcula rangos de bytes contiguos (u offsets), con cada rango comenzando en una nueva línea. Para asegurar esto, el archivo se divide por la cantidad de threads en la ejecución (en bytes), y se busca la inmediata línea posterior al offset encontrado para limitar cada chunk. De esta manera se divide aproximadamente en partes iguales el dataset, con cargas similares de trabajo, y sin romper líneas del archivo. 

- Asignación concurrente de I/O: Rayon distribuye estos chunks a los threads del pool. Cada thread trabaja con su propio file descriptor independiente de los otros threads, y cada uno de estos file descriptor está restringido a un chunk diferente del archivo total. Una vez tiene su chunk con el que va a trabajar (verificando estar dentro de los límites que le corresponden del archivo), aplica las transformaciones a cada fila que le corresponda.

De esta forma se garantiza un uso de memoria RAM bajo y constante, independientemente del tamaño total del archivo, ya que cada thread solo tiene en memoria los buffers de lectura y el registro actual que está procesando.

#### Procesamiento

La paralelización se estructura en dos fases principales sobre los rangos de bytes:

- Map: Cada thread procesa de forma independiente las filas de su chunk de bytes, y suma las métricas de la fila a las estadísticas de su propio chunk.

- Reduce: Una vez que cada thread termina de mapear, Rayon combina las estadísticas de todos los threads en un resultado final.

Aplicar MapReduce era uno de las mejoras posibles, y además permite tener un la fase del Join correspondiente al modelo con el que estamos trabajando. Con esto, una vez terminado el procesamiento de cada thread, y la posterior combinación, se termina el procesamiento completo del archivo.

### Transformaciones

Dentro del archivo CSV se aplican múltiples transformaciones:

- Primero, la fase `Map` aplica una transformación clave que es una agrupación por la clasificación de la conexión (columna del dataset: tunnel_parents label detailed-label). Cabe destacar que al ser una clasificación compuesta podría separarse y usar una clasificación más general (por ejemplo conexiones benignas o malignas), pero decidí que cada grupo sea más específico para dividir más cada archivo.

- Después, por cada grupo se aplican múltiples transformaciones de suma y conteo a diferentes columnas del dataset, para poder calcularl estadísticas de cada uno. De esta forma se pueden ver las estadísticas (lo que permitiría detectar características o patrones) de cada tipo de conexión.

Una vez terminado el procesamiento del archivo, se calculan promedios con las sumas y conteos obtenidos. Además se busca el máximo conteo de la columna service para obtener el servicio más común de cada grupo de la captura.

Al final se imprimen los resultados obtenidos por grupo, y se pueden ver múltiples grupos (dependiendo de qué y cuántos archivos CSV se utilicen) de la siguiente forma:

<div align="center">
<img width="40%" src="img/resultados.png">
</div>

### Performance

Para medir el tiempo de ejecución, el programa además calcula el tiempo y lo imprime por pantalla. Las siguientes capturas se obtienen al procesar aproximadamente $7,39$ $GB$ del `dataset18.csv`:

- Con $1$ threads:
    - Tiempo de ejecución: **160,67 segundos**
    - Máximo consumo de memoria: $26836$ $KB$ (aproximadamente $26,2$ $MB$)

<div align="center">
<img width="65%" src="img/fin_ejecucion_1_thread.png">
</div>

- Con $2$ threads:
    - Tiempo de ejecución: **79,95 segundos**
    - Máximo consumo de memoria: $28904$ $KB$ ($26,2$ $MB$)

<div align="center">
<img width="65%" src="img/fin_ejecucion_2_threads.png">
</div>

- Con $4$ threads:
    - Tiempo de ejecución: **61,62 segundos**
    - Máximo consumo de memoria: $26828$ $KB$ ($26,2$ $MB$)

<div align="center">
<img width="65%" src="img/fin_ejecucion_4_threads.png">
</div>

Cabe destacar que el análisis de rendimeinto en memoria se hizo con la herramienta `/usr/bin/time -v` combinado con el comando de ejecución, y se contrasto con `top`.

El análisis del consumo de memoria máximo confirman los cambios del consumo de memoria para procesar el archivo:
- Máximo consumo de memoria: En los tres casos la ejecución mantuvo un consumo máximo inferior a $29$ $MB$, con lo cual el uso de RAM es independiente de la cantidad de hilos de la ejecución (e incluso es similar en todos los casos).
- Consumo vs tamaño del archivo: Este consumo es menos del $0.4\%$ del tamaño total del archivo de $7,39$ $GB$, lo que prueba que no se carga el archivo en su totalidad en memoria, sino que se carga por chunks.

### Hardware

Detalles del hardware utilizado para implementar y probar este proyecto, con el cual se obtuvieron los tiempos de performance vistos arriba:

- Procesador: Intel Core i7-1255U.

- Núcleos: 10 núcleos físicos y 12 threads lógicos.

- Memoria RAM: 16 GB.

- Disco: NVMe SSD (WD PC SN740 de 512 GB)

 
## Conclusion

Claramente había errores en la implementación anterior que no permitían ver resultados correctos. No tener completo el patrón MapReduce, combinado con una paralelización ineficiente, y cargando el archivo completo en memoria, generaban tiempos de procesamientos elevados con más cantidad de threads, y hasta incluso, la terminación del proceso por parte de sistema operativo. La conclusión previa de que el trade-off de coordinación de hilos y acceso a memoria generaba un mayor tiempo de procesamiento era errada, por ende se puede concluir que la implementación previa era definitivamente ineficiente.

Viendo los resultados durante el desarrollo del proyecto, y analizando los resultados finales, claramente paralelizar con Fork-Join (aprovechando la independencia en el análisis de cada fila) mejora considerablemente la ejecución del procesamiento del dataset. Esta conclusión no cambió.

Pero complementado con los nuevos cambios, podemos ver que aumentar el número de hilos en la ejecución mejora el tiempo de procesamiento, comprobando que la implementación anterior tenía errores que empeoraban los resultados. A pesar de esto, se puede observar que la mejora de tiempo no tiene una correlación lineal con la cantidad de hilos utilizados; si bien hay una disminución del $50\%$ del tiempo de $1$ thread a $2$, solamente hay una disminución del $23\%$ pasando de $2$ a $4$ threads. Y por otro lado, tener un bajo consumo de memoria hace que el proyecto sea altamente escalable y robusto para procesar datasets de mayor tamaño que con el que se trabajó en las pruebas.

En resumen, el proyecto pasó de ser una aplicación inestable e inescalable a una solución más robusta y con mejor rendimiento.
