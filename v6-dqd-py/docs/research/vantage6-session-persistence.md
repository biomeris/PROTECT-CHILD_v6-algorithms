# Persistencia de dataframes de sesión en vantage6 5.x

Fuente: monorepo vantage6, rama `main`, commit `a97cc23` (chart/nodo `5.0.4-rc1`).
Rutas relativas a la raíz del repo. Investigado el 2026-11-30.

## Respuesta corta

**Sí, con condiciones.** Un dataframe de sesión es un fichero `<df_name>.parquet` en
`<task_dir>/sessions/sessionNNNNNNNNN/` del host del nodo. El nodo **no tiene ninguna
limpieza, expiración ni retención automática** de esos ficheros, y HQ tampoco. Sobreviven
a reinicios del pod/nodo, a `v6 node stop/start` y a upgrades, **siempre que**
`node.persistence.tasks.hostPath` apunte a un directorio estable del host (el chart
oficial lo monta como PersistentVolume `local` con `Retain`, no `emptyDir`).
Solo se borran con `DELETE /dataframe/<id>`, o a mano en el disco. Borrar la **sesión**
o la **colaboración** en HQ borra los metadatos en HQ pero **deja los ficheros
huérfanos en el nodo**. HQ y el nodo no se reconcilian: si falta el fichero, HQ sigue
mostrando el dataframe y las tareas sobre él fallan con estado `dataframe not found`.

## Hallazgos

### 1. Dónde se guardan
- `TASK_FILES_ROOT = "/app/tasks"` es el punto de montaje dentro del pod del nodo
  (`vantage6-node/vantage6/node/globals.py:57-59`).
- `SessionFileManager` crea `TASK_FILES_ROOT/sessions/session{id:09d}/` y escribe
  `state.parquet` (log de la sesión) y `<df_name>.parquet` por dataframe
  (`vantage6-node/vantage6/node/k8s/session_manager.py:35-53`, `98-111`).
  `dev.task_dir_extension` añade un subdirectorio, solo para entornos `v6 dev` (`:39-46`).
- Los jobs de algoritmo montan la carpeta de sesión con un volumen **hostPath** de tipo
  `Directory`: `Path(task_dir) / sessions/sessionNNN` → `/app/vantage6/task/session`
  (`vantage6-node/vantage6/node/k8s/container_manager.py:101`, `927-957`, `1046-1052`;
  `globals.py:55`). `task_dir` debe ser, por tanto, una ruta real del host.
- Docs: "each node creates a new session folder. In this folder, the dataframes and
  session log are stored" (`docs/technical_reference/algorithms/sessions.rst:198-208`).

### 2. Chart Helm oficial: volumen persistente, no efímero
- `charts/node/templates/node-configmap.yml:12`: `task_dir: {{ .Values.node.persistence.tasks.hostPath }}`.
- `charts/node/templates/node-task-volume.yml:1-25`: PersistentVolume `<release>-task-pv`,
  `persistentVolumeReclaimPolicy: Retain`, origen `local.path: <hostPath>`, con
  `nodeAffinity` fijada a `node.k8sNodeName`. Solo se crea si no existe (`lookup`).
- `charts/node/templates/node-task-volume-claim.yml:1-15`: PVC `<release>-task-pvc`.
- `charts/node/templates/node-deployment.yml:52-53`, `75-77`: el pod monta esa PVC en
  `/app/tasks`. No hay `emptyDir` en ningún template del chart del nodo.
- StorageClass `local-storage` con `kubernetes.io/no-provisioner`
  (`charts/node/templates/local-storage.yml:16-21`): con volúmenes `local` Kubernetes
  nunca borra los datos del disco al borrar el PV/PVC.
- `charts/node/values.yaml:63-68`: `hostPath` está **comentado** por defecto; hay que
  fijarlo. Ejemplo en `docs/node/node_config.yaml:62-72`.

### 3. Reinicios, redeploys y upgrades
- Arranque del nodo (`vantage6-node/vantage6/node/__init__.py:90-105`) y `cleanup()`
  (`:936-954`) no tocan ficheros: solo desconectan el socket y matan jobs de algoritmo
  (`container_manager.py:1714-1719`). No hay `rmtree` ni escaneo de `sessions/` en el
  nodo (grep `rmtree|unlink|shutil` en `vantage6-node/vantage6/node`: el único borrado
  es `session_manager.py:123`).
- `v6 node stop` hace `helm uninstall` (`vantage6/vantage6/cli/node/stop.py:94`): se
  borran los objetos PV/PVC, pero con volumen `local` + `Retain` los ficheros del host
  quedan; `v6 node start` (`vantage6/vantage6/cli/node/start.py:73`, `103-110`) vuelve
  a montar el mismo `hostPath`.
- `v6 node remove` borra config, logs y el secret de la clave privada, **no** el
  `task_dir` (`vantage6/vantage6/cli/node/remove.py:43-58`;
  `vantage6/vantage6/cli/common/remove.py:64-75`).
- Un upgrade de imagen solo cambia `node.image` en `helm install`; el formato de la
  ruta (`session{id:09d}`) no tiene migraciones en este código.

### 4. Limpieza automática / retención
- **Nodo:** ninguna. No existe TTL ni job de limpieza de sesiones.
- **HQ:** el único trabajo periódico es `runs_data_cleanup_days`
  (`vantage6-hq/vantage6/hq/__init__.py:118-124`, `474-492`;
  `vantage6-hq/vantage6/hq/controller/cleanup.py:17-79`). Vacía `run.result` (y
  opcionalmente `arguments`) de runs completados con más de N días. **No toca
  dataframes ni sesiones**, pero sí borra los *resultados de tareas compute* guardados
  en HQ. Desactivado por defecto; ejemplo `30` en `docs/hub/components/yaml/hq_config.yaml:76-85`,
  activable en el chart HQ (`charts/hq/templates/server/server-backend-configmap.yml:66-70`).

### 5. Qué borra los ficheros
| Acción | Metadatos HQ | Fichero en el nodo |
|---|---|---|
| `DELETE /dataframe/<id>` | Borra Dataframe y Columns (`vantage6-hq/vantage6/hq/resource/dataframe.py:435-461`) | Sí. Guarda `DataframeToBeDeletedAtNode` por nodo y emite `delete_dataframe` (`dataframe.py:463-485`, `websockets.py:707-728`). El nodo hace `unlink` y responde `dataframe_deleted` (`vantage6-node/vantage6/node/socket.py:183-204`, `session_manager.py:113-134`). Los nodos offline lo reciben al reconectar (`websockets.py:222-223`, `272-282`, `509-539`). |
| `DELETE /session/<id>?delete_dependents=true` | Borra session, dataframes, tasks, results (`resource/session.py:815-836`, `model/session.py:150-164`) | **No.** No se envía ningún evento al nodo: la carpeta `sessionNNN` queda huérfana. |
| Borrar colaboración (`delete_dependents`) | Llama a `session.delete()` (`resource/collaboration.py:663-672`) | **No** (mismo motivo). |
| Borrar estudio / usuario | No borran sesiones (`resource/study.py:700-717`, `resource/user.py:843-866`) | No. |
| Borrar nodo en HQ | Borra columnas y config (`resource/node.py:658-676`) | No. |
| `v6 node stop` / `remove`, reinicio pod | Nada | No (ver §3). |
| Borrado manual del `hostPath` / disco | Nada | Sí. |

Nota: el propio código marca la trazabilidad del borrado como pendiente
(`dataframe.py:453-456`, issue #1567).

### 6. Divergencia HQ ↔ nodo
- HQ guarda metadatos propios (nombre, `db_label`, `last_session_task`, columnas por
  nodo) en `vantage6-hq/vantage6/hq/model/dataframe.py:44-58`; no tiene copia de los
  datos ni comprueba la existencia del fichero.
- Al lanzar una tarea sobre un dataframe, el nodo lista los `*.parquet` de la carpeta de
  sesión y, si falta alguno, lanza `DataFrameNotFound`
  (`container_manager.py:1183-1233`) → el run termina con estado
  `RunStatus.DATAFRAME_NOT_FOUND` = `"dataframe not found"`
  (`container_manager.py:496-498`; `vantage6-common/vantage6/common/enum.py:164`). No
  hay re-extracción automática ni aviso en HQ hasta que se ejecuta una tarea.
- A la inversa, ficheros sin metadatos en HQ (tras borrar la sesión) simplemente se
  quedan en disco para siempre.

## Riesgos para usar una sesión como histórico de DQD

1. **Borrar la sesión o la colaboración desde la UI/API no limpia los nodos** (datos
   huérfanos con información de pacientes derivada) y a la vez **pierde el acceso** a
   ellos desde vantage6. Cualquier usuario con permiso `Session/Collaboration/Delete`
   puede hacerlo.
2. **Reutilización de IDs:** la carpeta se nombra solo por `session_id`. Si se recrea la
   base de datos de HQ o el nodo se conecta a otro HQ, una sesión nueva con el mismo ID
   verá los parquet antiguos (`session_manager.py:35-46`, `container_manager.py:1214-1220`).
3. **Pérdida silenciosa** si el admin del hospital borra/mueve el `hostPath`, cambia de
   máquina k8s (PV fijado a `k8sNodeName`) o no hace backup: HQ seguirá listando los
   dataframes y las lecturas fallarán con `dataframe not found`.
4. **Resultados en HQ caducan** si HQ activa `runs_data_cleanup_days`: lo que persiste
   es el parquet en el nodo; para releer un run antiguo hay que lanzar una nueva tarea
   compute sobre ese dataframe.
5. Sin retención ni cuota: con un dataframe por ejecución el disco crece sin límite
   (la `size` del PV local no se aplica como cuota).
6. Las sesiones con `session_restrict_to_same_image` pueden impedir leer dataframes con
   una imagen de algoritmo nueva (`resource/collaboration.py:339-390`, `486-487`).

## Qué debe configurar el administrador de cada nodo

- `node.persistence.tasks.hostPath`: ruta absoluta **estable y respaldada** del host
  (no `/tmp`); el chart lo usa tanto para el PV como para `task_dir`. El asistente
  `v6 node new` pregunta por una clave `task_dir` (`vantage6/vantage6/cli/node/new.py:191-196`)
  que el chart no lee; verificar que el YAML final contiene `persistence.tasks.hostPath`.
- `node.k8sNodeName` fijo (el PV `local` está ligado a ese host).
- `storageClass: local-storage` (o una equivalente sin provisioner) y no cambiar a una
  clase con `reclaimPolicy: Delete` + provisioner dinámico.
- Backups del directorio `<hostPath>/sessions/` y no borrarlo en mantenimientos.
- Acordar en la colaboración que nadie borre la sesión de histórico (o restringir los
  permisos `Session → Delete`).
