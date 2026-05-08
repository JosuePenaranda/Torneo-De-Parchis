# 🎲 Simulador de Parchís en C — Sistemas Operativos

## 📖 Descripción del Escenario

El proyecto consiste en un simulador del juego de **Parchís** implementado en lenguaje **C** bajo el sistema operativo **Linux**, donde los jugadores no son personas sino **procesos e hilos del sistema operativo** compitiendo entre sí.

---

## ⚙️ ¿Cómo funciona?

El programa se divide en dos partes principales:

### 🧑‍⚖️ `servidor.c`
Actúa como el **árbitro del juego**.

Se encarga de:
- Controlar los turnos
- Lanzar los dados
- Decidir qué jugador juega
- Mostrar el tablero en tiempo real
- Coordinar toda la lógica del juego

---

### 🎮 `cliente.c`
Representa a cada jugador del Parchís.

Se crean **4 procesos independientes**:
- 🔴 Rojo
- 🟢 Verde
- 🔵 Azul
- 🟡 Amarillo

Cada proceso jugador contiene:
- **4 hilos (`pthread`)**
- Cada hilo representa una ficha del tablero

---

# 🏆 Objetivo del Juego

Cada jugador debe:
1. Sacar sus fichas desde la **BASE**
2. Recorrer las **68 casillas**
3. Entrar al **pasillo final**
4. Llegar a la **META**

El primer jugador que logre meter sus **4 fichas** en la META gana la partida.

---

# 🧠 Conceptos de Sistemas Operativos Aplicados

| Concepto | Uso en el Proyecto |
|---|---|
| ⚙️ Procesos | Un proceso por jugador usando `fork()` |
| 🧵 Hilos | Un hilo por ficha usando `pthread_create()` |
| 🔒 Mutex | Protección de casillas compartidas |
| 🚦 Semáforos | Control del pasillo y meta |
| 🧠 Memoria Compartida | Todos los procesos ven el mismo tablero |
| 🌐 Sockets | Comunicación árbitro ↔ jugadores |
| 📨 Pipes | Envío de estadísticas al árbitro |
| 📬 Colas de Mensajes | Notificación de eventos |
| ⏱️ Scheduler | Round Robin con prioridades dinámicas |

---

# 🏗️ Arquitectura del Sistema

```text
                PROCESO PADRE
           servidor.c (Árbitro)
                      │
        ┌─────────────┼─────────────┐
        │             │             │
      fork()        fork()        fork()
        │             │             │
   ┌────────┐   ┌────────┐   ┌────────┐   ┌────────┐
   │Jugador │   │Jugador │   │Jugador │   │Jugador │
   │ Rojo   │   │ Verde  │   │ Azul   │   │Amarillo│
   │cliente │   │cliente │   │cliente │   │cliente │
   └────────┘   └────────┘   └────────┘   └────────┘
        │             │             │             │
   ┌────────┐   ┌────────┐   ┌────────┐   ┌────────┐
   │T0 T1 T2│   │T0 T1 T2│   │T0 T1 T2│   │T0 T1 T2│
   │   T3   │   │   T3   │   │   T3   │   │   T3   │
   └────────┘   └────────┘   └────────┘   └────────┘
