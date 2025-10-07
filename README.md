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
cargo run --<numero de threads>
```

### Funcionamiento
El proyecto consiste en una aplicación desarrollada en Rust que recibe un dataset de entrada en formato CSV, y paralelizando su lectura y procesamiento por medio del modelo Fork-Join, se le aplican ciertas transformaciones para calcular algunas estadísticas.

Como se tiene un gran volumen de datos y cada procesamiento es independiente línea a línea (y por ende también archivo a archivo), es muy útil y necesario el uso del modelo Fork-Join para poder acelerar la ejecución total del programa.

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

Por otro lado, el dataset ya está dividido en múltiples archivos CSV, en donde cada archivo representa una captura de tráfico diferente. Además, como el dataset en total tiene +40GB y a fines prácticos, solo se utilizaron para correr el programa los datasets $1$, $4$ $6$ y $15$.

Cabe destacar que el dataset $1$ está subido al repositorio en caso de querer probar el funcionamiento local (es el más liviano y rápido, pesa aproximadamente 60KB). El resto de los datasets son demasiado pesados así que **no** están subidos al repositorio, recomiendo descargarlos localmente en el link de Kaggle del dataset.

### Paralelización
Como dije antes, para poder procesar semejante volumen de datos se paraleliza la ejecución con el [crate de Rayon](https://crates.io/crates/rayon). Particularmente, se utiliza el iterador paralelo de `Rayon` que permite iterar paralelamente de forma segura (evitando race conditions) en grupo de hilos (el argumento de entrada del proyecto permite configurar cuántos hilos utilizar).

Esta paralelización se hace dos veces; primero para paralelizar los archivos y después para paralelizar cada línea.

Inicialmente había pensado procesar un solo archivo CSV de gran tamaño que contenga todo mi dataset, pero el problema fue que el tiempo de ejecución se disparaba, al punto que antes de terminar de ejecutarse el programa el SO mataba el proceso. Entonces, aproveché que el dataset ya está dividido para trabajar con archivos separados más livianos, e iterar el procesamiento de cada archivo paralelamente con `Rayon`.

Dentro de cada archivo, `Rayon` también me permite optimizar el procesamiento iterando todos los campos de cada línea paralelamente con función `par_iter`. De esta forma, cada línea se procesa independiente y paralelamente al resto, y puedo evaluar los campos de cada una para calcular las estadísticas propuestas.

### Transformaciones
Dentro de cada archivo CSV se aplican múltiples transformaciones:

Primero se aplica una transformación clave que es una agrupación por la clasificación de la conexión (columna: tunnel_parents label detailed-label). Cabe destacar que al ser una clasificación compuesta podría separarse y usar una clasificación más general, pero decidí que cada grupo sea más específico para dividir más cada archivo.

Después se aplican múltiples transformaciones de suma y conteo a diferentes columnas del dataset por cada grupo obtenido, para poder calcularles las estadísticas.

Una vez terminado el procesamiento del archivo, se calculan promedios con las sumas y conteos obtenidos. Además se busca el máximo conteo de la columna service para obtener el servicio más común del grupo.

Al final se imprimen los resultados obtenidos por grupo, y se pueden ver múltiples grupos (dependiendo de qué y cuántos archivos CSV se utilicen) de la siguiente forma:

<div align="center">
<img width="70%" src="img/resultados.png">
</div>

### Performance
Para medir el tiempo de ejecución, el programa además calcula el tiempo y lo imprime por pantalla. Las siguientes capturas se obtienen al procesar aproximadamente $4,09$ $GB$ de datos distribuidos en $4$ archivos CSV (dataset1.csv, dataset4.csv, dataset6.csv, dataset15.csv):

- Con $1$ thread: **150,03 segundos**

<div align="center">
<img width="60%" src="img/fin_ejecucion_1_thread.png">
</div>

- Con $2$ threads: **108,28 segundos**

<div align="center">
<img width="60%" src="img/fin_ejecucion_2_threads.png">
</div>

- Con $4$ threads: **170,56 segundos**

<div align="center">
<img width="60%" src="img/fin_ejecucion_4_threads.png">
</div>

Cabe destacar que he visto en diversas pruebas locales tiempos mejores (aproximadamente **50 segundos menos de tiempo de ejecución**) en las tres opciones de procesamiento (con $1$, $2$ y $4$ threads), de las cuales no tengo capturas pero considero importante mencionar.
 
## Conclusion

Viendo los resultados durante el desarrollo del proyecto, y analizando los resultados finales, claramente paralelizar con Fork-Join (aprovechando la independencia en el análisis de cada fila) mejora considerablemente la ejecución del procesamiento del dataset. Incluso se puede ver una mejora clara de usar $1$ thread a usar $2$ en las capturas de performance. Sin embargo, el costo de manejar múltiples hilos se vuelve contraproducente al tener más de $2$, y termina empeorando la performance general. Además al tener más threads, hay más competencia por el acceso a los archivos lo que genera un cuello de botella en la lectura de archivos.

### Posibles mejoras
- Optimizar las transformaciones con el patrón Map-Reduce
- Dividir cada archivo en chunks para limitar la lectura a la RAM y no sobrecargarla
- Optimizar el acceso a RAM para la lectura de los archivos
