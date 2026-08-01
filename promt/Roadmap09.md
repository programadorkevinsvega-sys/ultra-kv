# ROADMAP_09 - Paridad selectiva con Redis y diferenciacion estrategica

Estado del documento: PROPUESTA, NO INICIADA  
Depende de: Fases 0-8 de `roadmap/roadmap_01.md` (especialmente Fase 4 cerrada y
Fase 5.1 con RESP/Native funcionando).  
Objetivo: definir que subconjunto de funcionalidad de Redis se implementa,
en que orden, y que se descarta a proposito para no diluir el foco.

Regla de este documento: ninguna fase aqui se declara IMPLEMENTADA o CERRADA
sin gate, tests y evidencia cuantitativa, siguiendo el mismo estandar que
Fases 0-2 de `roadmap/roadmap_01.md`.

## 0. Por que este orden

Las fases estan ordenadas para que cada decision de alcance (que se hace y
que se descarta) quede documentada ANTES de escribir codigo de estructuras de
datos o seguridad. Sin eso, cada fase siguiente arriesga rehacerse si cambia
el criterio de que es "core" y que es "fuera de alcance".

## 1. Estado ejecutivo de este roadmap

| Fase | Nombre | Estado | Bloquea a |
|---|---|---|---|
| 9 | Decisiones de producto y alcance | NO INICIADA | 10, 11, 12 |
| 10 | Estructuras de datos core | NO INICIADA | Ninguna nueva; consume gate de Fase 5.1 |
| 11 | Seguridad granular y rate limiting | NO INICIADA | Ninguna nueva |
| 12 | Backlog explicito fuera de alcance v1 | NO INICIADA (documental) | Reabre solo si cambia estrategia de producto |

## 2. Fase 9 - Decisiones de producto y alcance

Estado: NO INICIADA  
Tipo: documental + ADRs, sin codigo de features nuevas.

### 2.1 Objetivo

Cerrar, por escrito y con ADR formal, las decisiones que hoy solo existen
como conversacion. Esta fase no agrega funcionalidad: fija el contrato de
producto que las Fases 10 y 11 deben cumplir.

### 2.2 Entregables

1. **ADR de licencia y sostenibilidad economica.** Decision formal de
   licencia con clausula anti-SaaS tipo BSL (Business Source License) o FSL
   (Functional Source License) para el motor core, con conversion automatica
   a licencia abierta tras un plazo fijo (3-4 anos), en vez de una licencia
   permisiva pura tipo BSD/MIT. Motivo: una licencia permisiva sin
   restriccion permite que AWS/Azure/GCP hosteen y vendan UltraKV como
   servicio administrado sin retribucion alguna a quien lo desarrolla y
   sostiene el equipo — es exactamente lo que forzo a Redis, MongoDB, Elastic
   y HashiCorp a abandonar licencias permisivas en su momento. El ADR debe
   incluir ademas:
   - **Modelo open core**: el motor base (RAM, Bitcask, TCP, Fases 0-3) bajo
     BSL/FSL, gratuito para autohosting. Cluster/sharding/quorum (Fase 7),
     ACLs avanzadas y rate limiting empresarial (Fase 11), y dashboards de
     observabilidad quedan como capa comercial separada, vendida con licencia
     distinta.
   - **Registro de marca** sobre el nombre "UltraKV" desde esta fase, para
     que cualquier fork o servicio de terceros no pueda usar el nombre ni
     generar confusion de mercado, siguiendo el precedente de MongoDB/Docker.
   - **Plan de servicio administrado propio** (UltraKV Cloud) a lanzar en
     cuanto Fase 5.1 este cerrada, para capturar el mercado de hosting antes
     que un proveedor cloud generico lo intente.
   - Registrar alternativas consideradas (permisiva pura, dual licensing,
     SSPL/Elastic License v2) y motivo de la eleccion final.
   - Este ADR es de estrategia de negocio, no asesoria legal: la redaccion
     exacta de las clausulas de no-competencia requiere revision de un
     abogado especializado en propiedad intelectual antes de publicarse.
2. **Contrato publico de "durabilidad por clave".** Tomar el contrato tecnico
   ya definido en Fase 4 de `roadmap/roadmap_01.md` (HOT/WARM/COLD/PERSISTENT) y
   redactarlo como documento de cara al cliente: que garantiza cada clase,
   que ventana de perdida acepta, y como se elige por operacion. Este es el
   argumento de venta principal frente a Redis (que decide durabilidad a
   nivel de instancia, no de clave).
3. **Definicion cerrada del subconjunto RESP soportado.** Lista explicita de
   comandos RESP que UltraKV soporta en v1 (ya se declaro "subconjunto" en
   Fase 5.1 de `roadmap/roadmap_01.md`, pero sin lista concreta). Debe incluir al
   menos: comandos de string, expiracion, e introspection basica (`PING`,
   `INFO`, `COMMAND`).
4. **Decision de alcance de estructuras de datos.** Documentar por que se
   eligen sorted sets y hashes como unico set de estructuras nuevas (Fase 10)
   y por que NO se persigue paridad total (listas, sets simples, JSON nativo,
   time series, probabilisticas, vector sets, array).
5. **Lista de exclusiones explicitas v1** (detalle en Fase 12): Lua/functions,
   Pub/Sub, Streams, motor de busqueda/query, vector search.

### 2.3 Tests / DoD

- ADRs mergeados en `roadmap/adr/` con numeracion siguiente a los de Fase 0.
- `roadmap/roadmap_01.md` referencia estos ADRs desde la seccion de Fase 5.1 y 4.
- Ningun ADR de esta fase contradice un cierre ya validado (Fase 0-3).
- Revision cruzada: el contrato de durabilidad por clave no promete nada que
  el codigo de Fase 4 no pueda cumplir todavia (evitar vender lo que no
  esta implementado).

### 2.4 Fuera de esta fase

- Cualquier codigo de estructuras de datos, ACLs o rate limiting: eso es
  Fase 10/11. Fase 9 solo fija el contrato que esas fases deben respetar.

## 3. Fase 10 - Estructuras de datos core

Estado: NO INICIADA  
Depende de: Fase 9 cerrada (decision de alcance formalizada) y Fase 5.1 con
Command Layer y RESP funcionando.

### 3.1 Alcance

Solo dos estructuras nuevas, elegidas por cubrir el ~80% de casos de uso
reales segun el analisis de Fase 9:

- **Hashes**: `HSET`, `HGET`, `HDEL`, `HGETALL`, `HEXISTS`, expiracion por
  campo (equivalente a `HEXPIRE` de Redis 8) si el contrato de durabilidad
  por clave lo permite a nivel de sub-campo.
- **Sorted sets**: `ZADD`, `ZRANGE`, `ZRANGEBYSCORE`, `ZREM`, `ZSCORE`,
  `ZCARD`, con soporte de rango y score.

Explicitamente fuera de Fase 10 (van a Fase 12 como backlog): listas, sets
simples sin score, JSON nativo, time series, estructuras probabilisticas,
vector sets, array de Redis 8.8.

### 3.2 Garantias requeridas

- Cada estructura respeta el contrato de clase (HOT/WARM/COLD/PERSISTENT)
  definido en Fase 4: una clave de tipo hash o sorted set puede ser
  `PERSISTENT` igual que un string.
- Limites de memoria por estructura (numero de campos/miembros, tamano de
  value) configurables via entorno, siguiendo el patron de `KvLimits`.
- El Command Layer de Fase 5.1 traduce estos comandos sin que
  domain/application conozcan detalles de RESP o Native.

### 3.3 Tests obligatorios

- `hash_operations_respect_storage_class`.
- `sorted_set_range_query_matches_reference_model` (property-based contra un
  modelo de referencia en memoria, mismo patron que Fase 0).
- `hash_field_limits_enforced_before_allocation`.
- `sorted_set_persistent_survives_sigkill_and_replay` (reutiliza el arnes de
  Fase 2).
- Fuzzing de parseo de comandos hash/sorted set en RESP y Native.
- Mutation testing sobre la logica de comparacion de scores.

### 3.4 DoD

- `artifacts/verify/fase10/latest.json` verde con las categorias anteriores.
- Matriz `fase10-testing-matrix.md` con el mismo formato que fase0/1/2.
- Benchmark reproducible (no smoke) comparando latencia de hash/sorted set
  vs el string base, documentando condiciones completas de hardware.

## 4. Fase 11 - Seguridad granular y rate limiting nativo

Estado: NO INICIADA  
Depende de: Fase 5.1 (auth basica + TLS) cerrada.

### 4.1 Alcance

1. **ACLs por patron de key y por comando.** Reglas tipo
   `permitir GET/HGET en patron user:*` por identidad autenticada, mas
   categorias por tipo de estructura (equivalente a las categorias `@read`,
   `@write` de Redis 8 pero acotadas al subconjunto de comandos de Fase 5.1
   y 10).
2. **Rate limiting nativo como primitiva del servidor**, no delegado al
   cliente via `INCR`+`EXPIRE`. Ventana deslizante configurable por
   identidad/patron de key.

### 4.2 Garantias requeridas

- Las reglas de ACL se evaluan en el Command Layer, antes de tocar
  domain/application, para no acoplar autorizacion a la logica de negocio.
- El rate limiter respeta el mismo principio de "sin bloqueo del hot path"
  que ya aplica el resto del motor: rechazo determinista, sin sleeps.
- Codigos de error de ACL/rate limit son deterministas y no filtran detalles
  internos, siguiendo el estandar ya cerrado en Fase 1/5.1.

### 4.3 Tests obligatorios

- `acl_denies_command_outside_granted_pattern`.
- `acl_category_covers_new_data_structures_from_fase10`.
- `rate_limiter_rejects_deterministically_under_window_pressure`.
- `rate_limiter_never_uses_sleep_for_synchronization` (mismo estandar de
  higiene de tests que Fase 0/1).
- Fuzzing de patrones de ACL malformados.

### 4.4 DoD

- `artifacts/verify/fase11/latest.json` verde.
- Matriz `fase11-testing-matrix.md`.
- Documentacion publica de las categorias de ACL disponibles y su
  equivalencia (o diferencia explicita) con las categorias de Redis 8.

## 5. Fase 12 - Backlog explicito fuera de alcance v1

Estado: NO INICIADA (documental, no bloquea nada)  
Tipo: lista viva de decisiones de exclusion, no implementacion.

### 5.1 Objetivo

Dejar registrado, con la misma seriedad que una fase activa, que se descarta
a proposito y por que. Esto evita que la exclusion se lea como omision.

### 5.2 Explicitamente fuera de v1

| Item | Motivo de exclusion | Reabre si |
|---|---|---|
| Lua scripting / functions | Proyecto propio; riesgo de sandboxing y seguridad no evaluado | Demanda de cliente concreta con caso de negocio |
| Pub/Sub | Cambia el modelo de consistencia y buffering del motor | Decision de producto explicita, no parche |
| Streams (con NACK, consumer groups) | Requiere modelo de datos y semantica de entrega propia | Igual que Pub/Sub |
| Motor de busqueda/query (tipo Redis Search) | Compite con casos de uso GenAI/RAG; fuera del foco KV puro | Solo si UltraKV pivotea a plataforma de datos, no motor KV |
| Vector sets / vector search | Requiere indices especializados (HNSW o similar) fuera del scope Bitcask/RAM actual | Igual que motor de busqueda |
| JSON nativo | Requiere parser/validador propio y semantica de paths | Evaluar solo despues de Fase 10 cerrada con evidencia de demanda |
| Time series | Estructura y compactacion propias, no reutiliza Bitcask tal cual | Evaluar como fase separada, no dentro de este roadmap |
| Estructuras probabilisticas (Bloom, Cuckoo, Count-min, Top-k, t-digest) | Bajo costo de implementar pero baja prioridad frente a hashes/sorted sets | Se puede insertar como Fase 10.1 si hay demanda antes de Fase 11 |
| Array de proposito general (tipo Redis 8.8) | Redundante con hashes/sorted sets para los casos de uso priorizados | Reevaluar tras metricas reales de uso de Fase 10 |

### 5.3 Regla de reapertura

Ningun item de esta tabla se implementa por presion de "paridad de
features". Se reabre unicamente si Fase 9 produce un ADR nuevo que
documente demanda real y prioridad sobre el trabajo de cluster/seguridad
(Fases 7/8 de `roadmap/roadmap_01.md`), que siguen teniendo prioridad de producto
sobre cualquier item de este backlog.

## 6. Orden recomendado de ejecucion

1. Fase 9 completa (ADRs) antes de escribir una linea de codigo de Fase 10/11.
2. Fase 10 (hashes + sorted sets) en paralelo con el cierre de Fase 4 de
   `roadmap/roadmap_01.md`, porque ambas dependen del mismo contrato de clase.
3. Fase 11 (ACLs + rate limiting) despues de Fase 5.1 cerrada, porque
   depende del Command Layer y auth basica ya funcionando.
4. Fase 12 se mantiene viva y se revisa en cada planning, sin bloquear
   ninguna otra fase.

## 7. Gate de este roadmap

Este documento no tiene gate propio ejecutable: es un roadmap de producto.
Cada fase (9, 10, 11) genera su propio gate (`scripts/verify_fase9.sh`,
`fase10`, `fase11`) siguiendo exactamente el patron de evidencia cuantitativa
de `artifacts/verify/faseN/latest.json` ya establecido en Fases 0-2.
