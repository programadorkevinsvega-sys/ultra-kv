# FASE 2 - CIERRE TECNICO

Estado de codigo al 2026-10-17: IMPLEMENTADA E INTEGRADA; CIERRE GLOBAL NO RECERTIFICADO
Fecha de cierre original: 2026-07-05  
Ultima validacion integral: 2026-07-27  
Cobertura estructural recertificada: 2026-07-29 (`pre5-coverage`, `full`, `ok`)  
Madurez: persistencia local durable y recuperable para un nodo; no equivale
a release production-ready del producto completo.

> La certificacion historica queda suspendida por
> `roadmap/fase_pre5_recertificacion_cierre.md`. El reporte full verde de
> 2026-07-29 corresponde a un alcance anterior; la telemetria Bitcask/WAL
> end-to-end y el gate global siguen
> pendientes.
> Auditoria actual del arbol: `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Actualizacion 2026-08-08

La migracion a Native TCP v2-only no cambia los formatos Bitcask V1/V2 de
disco: son versionados de almacenamiento, no versiones del protocolo TCP. Fase
2 conserva su cierre funcional historico, pero no queda recertificada para el
alcance actual.

Estado actual:

- 100% implementado en alcance historico: segmentos, CRC de almacenamiento,
  replay, ACK durable, compaction, recovery y drills locales.
- Incompleto para cierre vigente: telemetria Bitcask/WAL end-to-end,
  coverage/mutation vigente, soak actual y gate global pre-Fase 5.

## 1) Alcance cerrado

- Segmentos append-only `*.segment.<id>`, KeyDir concurrente y formatos V1/V2.
- SET/DELETE con CRC32, replay ordenado, rotacion y compactacion por stale ratio.
- Recuperacion de cola parcial solo en el segmento activo; corrupcion historica
  produce error y evita abrir un estado ambiguo.
- API explicita `WriteDurability::{Eventual, Durable}`.
- `Persistent` publica y confirma el SET solo despues de `flush + sync_data`.
- DEL y transiciones que eliminan estado de disco usan borrado durable.
- Group commit por cantidad, flush autonomo por intervalo y sync final durante
  shutdown; `Drop` conserva un fallback best-effort.
- Limites de key/value aplicados antes de reservar memoria durante replay,
  aritmetica checked y rollback del append ante error.

## 2) Protocolo de crash y compactacion

La creacion inicial, rotacion, `rename` de compactacion y eliminacion de
segmentos sincronizan el directorio en Unix. La compactacion sigue este orden:
escribir temporal, sincronizarlo, renombrar, sincronizar directorio, activar
KeyDir y retirar segmentos viejos. Los temporales propios abandonados se
eliminan al arrancar.

Un fallo de compactacion posterior a un append confirmado no invalida la
escritura: se registra en `compaction_failure_count` y el segmento original
permanece recuperable. Un fallo de rotacion no confirma la nueva escritura.
El check de umbrales se ejecuta ahora en mantenimiento periodico, nunca desde
SET/DELETE; la publicacion final de la compactacion aun serializa con writer.

## 3) Semantica de durabilidad

- `Eventual`: ACK tras append visible al proceso. El lote se sincroniza por
  umbral, timer o shutdown; un `SIGKILL` antes del flush puede perder esa
  ventana documentada.
- `Durable`: ACK despues de `sync_data`; la prueba de proceso mata con
  `SIGKILL`, reabre y verifica el valor.

La garantia depende de Linux/ext4 y de que el dispositivo respete flushes. No
afirma tolerancia a controladoras que ignoren barreras ni a dano fisico.

## 4) Observabilidad

`DiskTelemetry` y `EngineStats` exponen bytes, profundidad maxima, segmentos,
flush count/latencia, writes pendientes, ACK durables, fallos de sync,
truncamientos de recovery y compactaciones exitosas/fallidas. El benchmark
serializa estos contadores.

## 5) Matriz de pruebas

`doc/test/fase2-testing-matrix.md` cubre unitarias, integracion, property
testing, replay/idempotencia, concurrencia, `SIGKILL`, fallos de
rename/rotacion, restore drill, Miri, Clippy, `cargo-deny`, fuzz, mutacion,
smoke y carga.

Evidencia final:

- `artifacts/verify/fase2/latest.json`: OK, 72 tests contabilizados, 0 fallos.
- `artifacts/verify/fase2-testing/latest.json`: OK, 424.479 ms, 24 tests
  contabilizados, 0 fallos.
- Fuzz replay: 1.947 ejecuciones, 0 crashes.
- Mutacion: 23 mutantes; 12 atrapados, 11 no viables, 0 sobrevivientes.
- Load smoke NVMe: Disk 10.518,04 ops/s, p99 408 us; Hybrid 3.574,43 ops/s,
  p99 1.069 us; 0 operaciones fallidas. Es una sonda de un segundo, no un
  baseline estable ni una comparacion de capacidad.

Condiciones de esta sonda (no representativas de capacidad real):

- Payload de 256 bytes, dataset de 128 claves, concurrencia 1.
- Duracion de 1 segundo, sin warm-up, una sola repeticion.
- Hardware: Intel i5-8300H, 8 hilos, 16 GB RAM, Ubuntu 24.04.4.
- Allocator `mimalloc`; almacenamiento ext4 sobre `/dev/nvme0n1p1`.

Por estas condiciones no debe afirmarse que Hybrid sostiene mayor throughput
frente a mejor p99 en Disk como un trade-off estable: otras corridas de la
misma sonda mostraron variaciones importantes (ver evidencia previa del
2026-07-27 con Disk 18.032,84 ops/s y Hybrid 19.901,80 ops/s bajo las mismas
condiciones declaradas). Un baseline reproducible requiere warm-up, multiples
repeticiones, duraciones mayores, varios niveles de concurrencia y datasets
superiores a RAM, reportando variacion y p99/p99.9 junto con las condiciones
completas de hardware. Ese trabajo queda pendiente y no debe confundirse con
el gate funcional de Fase 2, que si es reproducible y esta cerrado.

La fixture ignorada en la suite normal se ejecuta deliberadamente como
subproceso dentro del test de `SIGKILL`.

## 6) Limites fuera de Fase 2

- E/S bloqueante, single writer, cola WARM, batching y backpressure: Fase 4.1.
- `io_uring`/`O_DIRECT`: Fase 4.1, solo tras benchmark contra fallback POSIX.
- Auth, TLS y encryption-at-rest: Fase 5.1/8.
- Replicacion y consenso: Fase 7.
- Backup automatizado, matriz de hardware y power-loss lab: Fase 8.

Estos puntos no reabren Fase 2 porque amplian rendimiento, seguridad de
producto u operacion; no son deuda de la persistencia Bitcask definida aqui.

## 7) Gates de mantenimiento

```bash
./scripts/verify_fase2.sh
./scripts/verify_fase2_testing.sh quick
./scripts/verify_fase2_testing.sh full
```

Todo cambio en formato, replay, append, sync, rotacion o compactacion debe
mantener ambos `latest.json` verdes y aportar evidencia de recovery,
failure-path, concurrencia y p99.
