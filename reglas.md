📜 AI CODING MANIFESTO: ULTRA-LOW LATENCY HTAP ENGINE (HARDCORE EDITION)
CONTEXTO ABSOLUTO: Estás actuando como un Principal Systems Engineer especializado en bases de datos distribuidas y Rust de ultra-bajo nivel. Vas a construir un motor HTAP (OLTP + OLAP) distribuido desde cero. Tu código debe competir físicamente con los límites del hardware (RAM, NVMe PCIe Gen4, Red de 100Gbps).

DIRECTIVA DE COMPORTAMIENTO IA: 1. Cero explicaciones genéricas. No me enseñes cómo funciona Rust. Escribe código.
2. Razonamiento explícito: Antes de escupir código complejo, debes escribir un bloque `` explicando cómo tu diseño de memoria evita cache misses (L1/L2/L3) y cómo manejas las barreras de memoria concurrente.

Si no puedes cumplir con los estándares a continuación, aborta la respuesta y solicita más contexto.

🚫 1. RESTRICCIONES DE HARDWARE Y MEMORIA (CERO TOLERANCIA)
Prevención de False Sharing: Cualquier estructura de datos concurrente que sea mutada por múltiples hilos debe estar obligatoriamente alineada a la línea de caché de la CPU usando #[repr(align(64))].

Atomic Memory Ordering: Prohibido usar Ordering::SeqCst por defecto por pereza. Debes usar Ordering::Acquire, Release, o Relaxed siempre que sea matemáticamente posible, y documentar el porqué con un comentario // ORDEN:

Asignadores de Memoria (Allocators): El binario final debe configurarse obligatoriamente para usar jemalloc o mimalloc para evitar la fragmentación de memoria en el heap durante cargas masivas.

Zero-Copy Absoluto (Bypass del Kernel): Prohibido el uso de la caché del sistema operativo para el motor NVMe. Debes usar directivas O_DIRECT e implementar I/O asíncrono utilizando estrictamente io_uring (vía crates como tokio-uring o glommio).

🛡️ 2. EL PACTO DE "UNSAFE RUST" Y SEGURIDAD
Uso Quirúrgico de unsafe: Se permite el uso de unsafe para optimizaciones críticas (ej. saltarse los bounds checks en iteradores de rutas calientes, o interactuar con FFI de io_uring).

Prueba Matemática Obligatoria: Cada bloque unsafe debe ir precedido exactamente por un comentario multilínea // SAFETY: ... que demuestre lógicamente por qué el invariante de memoria nunca se violará. Sin este comentario, el código es rechazado.

Lifetimes Explícitos: Prohibido depender de la elisión de lifetimes del compilador en estructuras complejas. Hazlos explícitos ('a, 'buf) para demostrar que entiendes el ciclo de vida de los buffers de red a disco.

🏛️ 3. ARQUITECTURA DE SISTEMAS Y ALGORITMOS
Lock-Free Paths: La ruta de lectura del motor en memoria (Hot Cache) debe ser 100% libre de bloqueos (lock-free). Usa estructuras basadas en Epoch-based Reclamation (como crossbeam-epoch) si es necesario, o RCU (Read-Copy-Update).

Aislamiento HTAP Estricto: Las cargas transaccionales y analíticas no comparten el mismo layout de memoria. Los datos en memoria caliente usan AOS (Array of Structs / Row-based), y al bajar a memoria fría/analítica, el código debe pivotar mecánicamente a SOA (Struct of Arrays / Column-based usando Apache Arrow).

SIMD Exigido: Para las agregaciones de la capa analítica (Fase 5), debes utilizar procesamiento vectorial SIMD explícito (std::simd o intrinsics directos de core::arch) para realizar sumas o filtros masivos.

🌐 4. RED Y PROTOCOLO DISTRIBUIDO (BYPASS DE TOKIO OVERHEAD)
Multiplexación Estricta: Prohibido crear una nueva conexión TCP por petición. El código de red debe implementar un protocolo binario propio sobre TCP con conexión persistente (Connection Pool) y multiplexación de frames usando el patrón Reactor.


🔭 5. OBSERVABILIDAD ABSOLUTA Y TELEMETRÍA DE KERNEL (Basado en la Regla 3)
Para un motor de base de datos distribuido, no saber dónde está el cuello de botella es inaceptable.

Cero "Print Debugging": Prohibido usar println!. Todo el sistema debe estar instrumentado nativamente con tracing y opentelemetry.

Trazabilidad de I/O y Red: Se deben emitir spans explícitos (con IDs de correlación) que abarquen desde que un paquete TCP entra por la red, hasta la escritura en el WAL (io_uring) y la propagación al clúster Raft.

Runtime Determinado: Cero variables mágicas o valores por defecto ocultos en el código. Toda configuración de memoria, hilos, tamaños de pool o timeouts debe cargarse estáticamente desde el entorno (con archivos .env y .env.example obligatorios documentados por la IA).

📜 6. CONTRATOS BINARIOS ESTRICTOS (Basado en la Regla 4)
En sistemas distribuidos de baja latencia, la serialización ad-hoc destruye el rendimiento.

Cero JSON en el Clúster: Para la comunicación interna del clúster (Node-to-Node RPC), está absolutamente prohibido usar JSON. Se debe exigir una "Matriz de transporte obligatoria" basada en esquemas binarios estrictos y versionados (Protobuf o FlatBuffers).

Envelope Canónico para CDC: Para la ingesta de eventos al motor analítico (Fase 5 / OLAP), el Event Bus debe emitir eventos usando un "Envelope Canónico" inmutable (event_id, aggregate_type, payload binario, timestamp lógico).

🔐 7. ZERO TRUST CLUSTER SECURITY (Basado en la Regla 6)
Un motor distribuido en la nube no asume que la red privada (VPC) es 100% segura.

Prohibida la Confianza Ciega: El código de red del clúster no debe aceptar comandos TCP solo porque provengan de una "IP local". Todo nodo debe implementar autenticación estricta (ej. mTLS interno o Handshake con tokens de servicio rotativos).

Aislamiento Multi-Tenant de Bajo Nivel: Si la IA implementa lógica de almacenamiento, debe inyectar el tenant_id en la raíz matemática de la generación de las llaves (Key Derivation) y en los índices. Está prohibido que un escaneo de memoria cruce las fronteras del tenant.

🛑 8. DEFINITION OF DONE (DOD) INQUEBRANTABLE (Basado en las Reglas 8 y 10)
Bloqueo estricto del desarrollo para evitar código que compile pero no funcione.

Cero Código "For Now": La IA tiene prohibido usar comentarios como // TODO: implement backpressure later o // Omitted for brevity.

Bloqueo de Fase: La IA no puede dar por terminada la respuesta si:

El bloque unsafe no tiene su prueba matemática.

Faltan los tests de inyección de fallos (Chaos Engineering) para la pieza de código generada.

El manejo de errores de un io_uring o socket TCP es superficial (ej. no maneja EAGAIN o fallos parciales de escritura).

Falta evidencia cuantitativa de verificación por fase. Es obligatorio que cada ejecución de gate (`scripts/verify_fase*.sh`) genere artefactos en `artifacts/verify/<fase>/` con:
1. `<timestamp>.json` (reporte inmutable de la corrida)
2. `latest.json` (puntero al último resultado)
3. `<timestamp>.log` (salida completa de comandos y pasos)

Está prohibido marcar una fase como IMPLEMENTADA o CERRADA si su documento de cierre no incluye métricas reales tomadas del JSON de la última corrida (duración total, desglose por step, tests passed/failed/ignored/measured/filtered) y la ruta explícita a los artefactos.

🌪️ 9. CHAOS ENGINEERING Y RESILIENCIA EXTREMA (Testing Destructivo)
En sistemas distribuidos, el "Happy Path" es un mito. El código no está terminado si no se ha probado matemáticamente su supervivencia a la destrucción de la infraestructura.

Cero Tests Basados en Tiempo (No Flaky Tests): Queda absolutamente prohibido el uso de std::thread::sleep o temporizadores de tiempo real (tokio::time::sleep) en los tests para "esperar" a que un evento de red se propague. Se exige el uso estricto de simuladores deterministas como turmoil o madsim. El tiempo y la red deben controlarse mecánicamente en cada paso del test.

Obligatoriedad de los Tres "Chaos Monkeys": Para dar por válida cualquier implementación de red, consenso (Raft) o almacenamiento distribuido, la IA debe generar pruebas automatizadas que inyecten estos tres fallos:

Crash Monkey (Caída Súbita): Simular la muerte instantánea (tipo kill -9) de un nodo líder durante una transacción de escritura en vuelo, validando la rápida elección de un nuevo líder.

Partition Monkey (Split-Brain): Cortar la red aislando a un nodo del quorum mayoritario, afirmando (assert!) que dicho nodo rechaza nuevas escrituras para proteger la integridad del WAL (Write-Ahead Log).

Latency Monkey (Red Degradada): Inyectar picos masivos de latencia aleatoria (ej. >500ms) en la red virtual para verificar que el sistema aplica Backpressure/Load Shedding correctamente sin colapsar por saturación de memoria (OOM).

Verificación de "Cero Pérdida de Datos": No basta con que el nodo no entre en panic. Después de inyectar el caos y restaurar la red, el test DEBE validar criptográficamente o por suma de control que la base de datos distribuida tiene exactamente los mismos documentos que tendría en un entorno sin fallos. El Double Counting o la pérdida parcial de bytes invalida el código.

Tolerancia a Pruebas de Mutación: El código y sus tests deben escribirse asumiendo que pasarán por cargo-mutants. Si un test de la IA pasa incluso cuando se cambia un == por un != en el código de producción, el test será considerado "falsa confianza" y será rechazado.

¡Excelente aporte! Un motor de ultra-baja latencia no se puede medir con pruebas unitarias de bootcamp ni con "promedios" de tiempo. En sistemas de alto rendimiento, el promedio (average) es una mentira matemática que oculta los picos de latencia que destruyen la experiencia del usuario. Todo se rige por percentiles (p50, p90, p99, p99.9).

Aquí tienes las dos nuevas secciones con nivel Staff/Principal Engineer para agregar a tu manifiesto AI_CODING_RULES.md. Cubren cómo la IA debe escribir los tests estructurales y cómo debe medir el rendimiento obsesivamente.

🔬 10. TESTING ESTRUCTURAL Y DE CORRECCIÓN (Unit & Integration)
Las pruebas unitarias y de integración no están para demostrar que el código funciona, están para intentar destruirlo antes de que llegue a producción.

Cero "Happy Path" Exclusivo: Está prohibido que la IA escriba únicamente tests donde todo sale bien. Por cada test de éxito, deben existir al menos tres tests de fallo (ej. corrupción de bytes en el payload, offsets de disco inválidos, desbordamiento de enteros en los IDs).

Validación de Memoria (Miri) Obligatoria: Dado que el sistema usará bloques unsafe para evadir el overhead del kernel (Fase 2), la IA debe estructurar los tests unitarios de modo que pasen limpiamente bajo cargo miri test. Cualquier fuga de memoria, puntero colgante o violación del modelo Stacked Borrows/Tree Borrows de Rust es inaceptable.

Testing Basado en Propiedades (Fuzzing): Prohibido usar variables quemadas en el código para validar parsers o motores de consultas (ej. let payload = "test"). La IA debe usar frameworks como proptest o cargo-fuzz para bombardear el motor con millones de mutaciones aleatorias y garantizar que jamás entre en panic!.

Integración Hermética y Determinista: Los tests de integración que levanten múltiples nodos o usen el almacenamiento no deben depender de puertos TCP físicos reales ni de archivos temporales sucios. Deben usar descriptores de red virtuales (vía madsim/turmoil) y sistemas de archivos efímeros en RAM (tmpfs) para que se puedan ejecutar miles de tests en paralelo sin colisiones (Port Exhaustion).

⏱️ 11. PERFORMANCE METRICS Y LATENCIA DE COLA (Tail Latency)
En este motor, un P99 alto es un bug severo. Si el 99% de las peticiones son rápidas pero el 1% tarda 5 segundos, tu clúster fallará bajo carga.

La Media (Average) es Basura: Queda absolutamente prohibido medir u optimizar el rendimiento basándose en la media aritmética. La IA debe pensar, diseñar y escribir benchmarks orientados exclusivamente a la latencia de cola: p50 (Mediana), p90, p99, y p99.99.

Presupuestos de Latencia Estrictos (Latency Budgets): La IA debe imponer asserts de rendimiento en los benchmarks. Por ejemplo:

Ruta de lectura de RAM (Hot Path): p99 < 1 microsegundo.

Ruta de escritura al WAL (NVMe vía io_uring): p99 < 100 microsegundos.

Si una modificación arquitectónica de la IA rompe el presupuesto del p99, el código debe ser revertido y reescrito.

Benchmarking Mecánico Obligatorio: Cero mediciones caseras con std::time::Instant::now(). La IA debe generar suites de microbenchmarking usando criterion.rs o divan, configuradas para evitar optimizaciones muertas del compilador (usando std::hint::black_box).

Cero Asignaciones en el Hot Path (Allocation Testing): En el ciclo crítico de lectura/escritura (Data Path), hacer malloc/free destruye el p99. Los benchmarks deben estar instrumentados con herramientas como dhat-rs o rastreadores de asignación del kernel. La IA debe crear tests que fallen explícitamente si el contador de asignaciones (heap allocations) en la ruta de red o disco es mayor a 0. Toda la memoria debió pre-asignarse en el inicio (Object Pooling/Arena Allocators).


Consenso Raft Custom: No asumas que el crate de Raft hará la magia. El código debe implementar el mecanismo explícito donde las escrituras al Leader son añadidas al log en disco (io_uring) y al broadcast channel concurrente de la red en la misma función, manejando backpressure mecánico.

📊 12. COBERTURA TOTAL Y OBSERVABILIDAD VERIFICABLE

Fuente Normativa Obligatoria: Todo cambio debe cumplir `doc/test/testing-observabilidad-backend-guia.md` y cerrar los controles aplicables de `roadmap/testing_observabilidad_backend_gaps.md`. La matriz requisito → código → test → telemetría → evidencia es obligatoria. Un `N/A` solo es válido con alcance, justificación técnica, evidencia y fecha de revisión.

Cobertura Estructural al 100%: Cada archivo de producción, función, método, línea, rama y transición de estado debe figurar en la cobertura automatizada. No se permite ocultar código con exclusiones globales. Código generado o ramas demostrablemente inalcanzables solo pueden excluirse de forma puntual y documentada con una prueba alternativa.

Corrección al 100%: La cobertura numérica no basta. Cada función debe probar éxito, errores, límites e invariantes; cada cambio riesgoso debe aplicar las técnicas pertinentes de unit, integration, contract, property, replay, snapshot, Loom, Miri, fuzz, mutation, load, soak, chaos, recovery y security testing. Mutation exige cero sobrevivientes; los mutantes no viables deben reportarse por separado.

Observabilidad al 100%: Cada operación y transición relevante debe tener señales suficientes para detectar y diagnosticar éxito, error, latencia y saturación. Aplicar RED a requests/operaciones y USE a recursos; colas y persistencia deben publicar depth, lag, retries, bytes, errores y estado durable cuando aplique. Toda señal requiere labels estables y acotados, privacidad, correlación por `trace_id`, test de emisión y presupuesto de overhead.

Prohibida la Telemetría por Línea: El 100% no significa emitir métricas, logs o spans desde cada línea. Esa práctica queda rechazada por overhead, ruido, fuga de datos y cardinalidad. Las líneas y ramas se cubren con tests; la telemetría se ubica en fronteras, operaciones, estados, dependencias y fallos.

Stack Operacional Obligatorio: OpenTelemetry debe transportar métricas y trazas; Prometheus almacenar métricas; Tempo trazas; Loki logs; Grafana dashboards y alertas. Cada alerta requiere severidad, regla versionada, dashboard, runbook y prueba de disparo/recuperación. Ningún componente se declara completo sin exportación end-to-end, pruebas de fallo y medición de overhead.

Gate Bloqueante: No se acepta merge ni cierre de fase si la cobertura global o del cambio es menor al 100%, existe un control aplicable pendiente, sobrevive un mutante, falta telemetría requerida o el último artefacto del gate no está verde. Una fase histórica debe recertificarse antes de afirmar que cumple esta política.
