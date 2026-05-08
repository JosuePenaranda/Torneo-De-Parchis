1. Descripción del Escenario

El proyecto consiste en un simulador del juego de Parchís implementado en lenguaje C bajo el sistema operativo Linux, donde los jugadores no son personas sino procesos e hilos del sistema operativo compitiendo entre sí.

¿Cómo funciona?
El programa se divide en dos partes principales:
•	servidor.c actúa como el árbitro del juego. Es el proceso principal que controla los turnos, decide quién juega, lanza los dados y muestra el tablero en pantalla en tiempo real.
•	cliente.c actúa como cada jugador. Se crean 4 jugadores (Rojo, Verde, Azul, Amarillo), cada uno es un proceso independiente con 4 hilos, donde cada hilo representa una ficha en el tablero.

Objetivo del juego
Cada jugador intenta llevar sus 4 fichas desde la BASE, recorrer las 68 casillas del circuito, entrar al pasillo y llegar a la META. El primero en meter las 4 fichas a la META gana.

¿Qué conceptos de Sistemas Operativos aplica?

Concepto	Uso en el proyecto
Procesos	Un proceso por cada jugador con fork()
Hilos	Un hilo por cada ficha con pthread_create()
Mutex	Protege cada casilla del tablero
Semáforos	Controlan acceso al pasillo y la meta
Memoria Compartida	Todos ven el mismo tablero
Sockets	Árbitro se comunica con jugadores
Pipes	Jugadores envían estadísticas al árbitro
Colas de Mensajes	Jugadores notifican eventos entre sí
Scheduler	Round Robin con prioridades dinámicas

2. Diagrama de los Procesos e Hilos Creados

Diagrama de Arquitectura del Sistema
PROCESO PADRE — servidor.c (Árbitro)
fork () — crea 4 procesos hijo
Jugador Rojo
cliente.c	Jugador Verde
cliente.c	Jugador Azul
cliente.c	Jugador Amarillo
cliente.c
4 Hilos (pthreads)
T0 · T1
T2 · T3	4 Hilos (pthreads)
T0 · T1
T2 · T3	4 Hilos (pthreads)
T0 · T1
T2 · T3	4 Hilos (pthreads)
T0 · T1
T2 · T3

Lo que significa cada parte:
•	Proceso Padre — el servidor, es el árbitro que controla todo
•	Procesos Hijo — creados con fork(), uno por cada color jugador
•	T0–T3 — los 4 hilos creados con pthread_create() dentro de cada proceso hijo, cada hilo representa una ficha






3. Explicación de cómo Evitaron el Interbloqueo (Deadlock)

Un deadlock ocurre cuando dos o más hilos se quedan esperando recursos que el otro tiene bloqueados, y ninguno puede avanzar.
En el proyecto se evitó de 3 formas:

1.	Orden fijo de adquisición de mutex
Siempre se adquiere primero mutex_tablero y luego mutex_casilla, nunca al revés. Si todos los hilos siguen el mismo orden, ninguno puede quedar esperando en círculo.

Correcto:    mutex_tablero → mutex_casilla
Peligroso:   mutex_casilla → mutex_tablero (en otro hilo)

2.	Timeout en el servidor
El árbitro no espera indefinidamente la respuesta de un jugador. Usa select() con un límite de 3 segundos y si no responde, simplemente continúa con el siguiente turno.

3.	Un solo hilo mueve por turno
Con la variable hilo_procesando, solo un hilo de los 4 procesa el dado a la vez. Los otros esperan, evitando que dos hilos compitan por las mismas casillas al mismo tiempo.

4. Justificación de la Elección del Algoritmo de Planificación

Se implementaron dos algoritmos combinados:

4.	Round Robin
Se eligió porque es justo por naturaleza, todos los jugadores reciben el turno en igual orden:

Rojo → Verde → Azul → Amarillo → Rojo...

Ningún jugador se queda sin turno indefinidamente. Esto refleja exactamente cómo funciona el Parchís real, donde cada jugador juega por turnos.

5.	Prioridades Dinámicas
Se añadió como complemento al Round Robin. Cuando un jugador tiene una ficha en el pasillo (cerca de meta), el scheduler le otorga un quantum mayor (3 lanzamientos en lugar de 2).

Se eligió porque:
•	Simula la tensión del juego real — cuando alguien está a punto de ganar, el juego se vuelve más intenso.
•	Es dinámico — la prioridad no es fija, sino que cambia según el estado del juego.
•	No es injusto — todos pueden obtener esa prioridad si llegan al pasillo.

Combinación de ambos:
Turno normal:       quantum = 2 (Round Robin puro)
Ficha en pasillo:   quantum = 3 (Round Robin + Prioridad)

5. Descripción de los Mecanismos de Comunicación Utilizados

Se usaron 4 mecanismos distintos:

6.	Sockets TCP
•	Entre el servidor (árbitro) y cada proceso jugador.
•	El árbitro envía comandos: a quién le toca, el valor del dado, quién ganó.
•	El jugador responde con un ACK confirmando que procesó el movimiento.

7.	Pipes
•	Comunicación directa padre → hijo al final del juego.
•	Cada jugador envía sus estadísticas finales al árbitro por su pipe.
•	Movimientos realizados, fichas comidas, dados lanzados.

8.	Colas de Mensajes (msgget / msgsnd / msgrcv)
•	Comunicación entre jugadores para notificar eventos del juego.
•	Cuando una ficha come a otra se envía un mensaje a la cola.
•	Cuando una ficha se mueve también se notifica.

9.	Memoria Compartida (shmget / shmat)
•	Todos los procesos ven el mismo tablero en tiempo real.
•	Contiene las posiciones de todas las fichas, el turno actual y el estado del juego.
•	Es el mecanismo más importante porque permite que todos los procesos estén sincronizados.
