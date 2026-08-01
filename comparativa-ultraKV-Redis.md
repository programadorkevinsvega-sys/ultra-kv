# Comparativa: UltraKV (roadmap completo) vs Redis 8.x / Valkey

Estado del documento: ANALISIS ESTRATEGICO, NO UN CIERRE TECNICO  
Ultima reconciliacion interna: 2026-07-29  
Alcance: escenario hipotetico con Fases 0-12 de `roadmap/roadmap_01.md`
completamente cerradas. No describe la madurez actual de UltraKV ni certifica
afirmaciones externas sobre Redis/Valkey.  
Nota: ninguna fila de este documento sustituye evidencia cuantitativa propia;
donde UltraKV aun no tiene benchmark reproducible, se marca explicitamente
como "sin veredicto".

## Comparativa por dimension

| Dimension | UltraKV (roadmap completo) | Redis 8.x / Valkey | Quien gana |
|---|---|---|---|
| Lenguaje / memory safety | Rust safe por defecto; `unsafe` acotado al backend directo y verificado con Miri | C, con historial de CVEs de memoria | **UltraKV** en aislamiento estructural; la seguridad total depende de gates vigentes |
| Durabilidad | Por clave: HOT/WARM/COLD/PERSISTENT, ACK tras `sync_data` verificado con `SIGKILL` real | Por instancia: RDB/AOF con ventana de perdida configurable globalmente, no por key | **UltraKV** — tu argumento de venta mas fuerte |
| Protocolo | RESP acotado de Fases 5.1/12 + Native versionado con negociacion de capacidades | RESP completo, decadas de clientes en todos los lenguajes | **Redis** — UltraKV planifica compatibilidad parcial deliberada |
| Estructuras de datos | Strings + hashes + sorted sets (decision deliberada de alcance) | Strings, listas, sets, hashes, sorted sets, JSON, time series, 5 estructuras probabilisticas, vector sets, array | **Redis** — por un margen enorme; tu Fase 12 lo deja fuera a proposito |
| Busqueda / vectores (GenAI-RAG) | Fuera de alcance explicito | Motor de busqueda con escalado horizontal/vertical, vector sets nativos | **Redis** — capturo ese caso de uso, tu no compites ahi |
| Mensajeria (Pub/Sub, Streams) | Fuera de alcance explicito | Streams con NACK, consumer groups, Pub/Sub maduro | **Redis** — no puedes vender "reemplazo total" mientras esto no exista |
| Scripting en servidor | Fuera de alcance explicito | Lua / Functions | **Redis** |
| Rate limiting | Planificado en Fases 5.1/12 | Disponible en el producto comparado | **Sin veredicto** hasta implementar y medir UltraKV |
| ACLs | Planificadas por identidad, comando y patron en Fases 5.1/12 | Implementacion madura y granular | **Redis** mientras UltraKV no cierre el alcance |
| Cluster / replicacion | Fase 7, sharding + quorum + mTLS entre nodos | Redis Cluster y replicacion llevan anos en produccion a gran escala | **Redis** — brecha de madurez operativa, no solo de features |
| Observabilidad / SLOs auditables | OTEL end-to-end + regresion automatica de p99 con evidencia reproducible por gate | Buena telemetria, pero el marketing de rendimiento no siempre expone metodologia con ese rigor | **UltraKV** — diferenciador real si lo mantienes disciplinado |
| Licencia | Decision pendiente de ADR y revision legal en Fase 12 | Debe revalidarse contra la licencia vigente antes de publicar | **Sin veredicto** |
| Ecosistema / madurez / clientes | Nace en 2026, sin comunidad, sin SDKs en multiples lenguajes | 17 anos, clientes oficiales en Python/Node/Java/Go/.NET, Redis Insight, RIOT, soporte enterprise | **Redis** — por goleada, y esto no lo cierra ningun roadmap tecnico |
| Rendimiento bruto medido | Hay baselines Native/Bincode vs RESP y POSIX/io_uring, pero no comparacion mismo protocolo ni soak final | Debe medirse en el mismo host, protocolo y metodologia | **Sin veredicto** |

## Donde ganas de verdad (no solo "en papel")

Tres cosas sobreviven cualquier escrutinio tecnico serio, porque estan
respaldadas por gates ejecutables desde Fase 0, no por promesas:

1. **Durabilidad por clave** — nadie en el espacio Redis/Valkey ofrece esto
   dentro de un mismo servidor sin montar dos sistemas separados.
2. **Memory safety verificado, no asumido** — Rust safe por defecto, `unsafe`
   focalizado y Miri reducen el riesgo de memoria sin afirmar ausencia total de
   defectos.
3. **Cobertura estructural auditable** — el gate `full` vigente certifica
   100% canonico de funciones, lineas, regiones, ramas y archivos; mutation y
   recertificacion operacional siguen siendo controles separados.

## Donde Redis sigue ganando aunque cierres TODO tu roadmap

Esto es importante decirlo sin adornos: incluso con Fases 0-12 cerradas,
UltraKV **no es** un reemplazo de Redis en el sentido amplio. Es un motor KV
puro con durabilidad superior, no una plataforma de datos. Redis Search,
vectores, streams, Lua y JSON nativo capturan casos de uso (GenAI/RAG,
mensajeria, logica embebida) que tu Fase 12 descarta a proposito. Y la
brecha de ecosistema — clientes maduros, comunidad, 17 anos de produccion —
no se cierra con ningun gate tecnico, se cierra con tiempo y adopcion real.

## Posicionamiento honesto final

UltraKV con el roadmap completo no compite por ser "Redis pero mejor en
todo". Compite por un nicho especifico: **cache/KV de alto rendimiento con
garantias de durabilidad granulares y memory safety verificable, para
organizaciones donde la licencia y la seguridad de memoria son criterios de
compra tan importantes como la velocidad** — bancos, salud, gobierno, o
cualquier equipo que hoy usa Redis + otra base solo para tener durabilidad
selectiva. No es competencia para quien necesita streams, vectores o
scripting; para ese caso, Redis (o Valkey) sigue siendo la respuesta
correcta y el roadmap lo admite.

La estrategia de licencia se analiza por separado en
`porblema-de-licenciamiento.md`; no es una decision aceptada hasta que exista
el ADR y la revision legal definidos por Fase 12.
