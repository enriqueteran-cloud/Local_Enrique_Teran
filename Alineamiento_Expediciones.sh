#!/bin/bash -l

# ------------------------------------------------------------------
# Alineamiento_Expediciones.sh
# Proceso: BQ -> listar expediciones entregadas en Netkia -> SOAP deliveryNotification
# ------------------------------------------------------------------

set -u

# --------------------------------------------------
# Funciones comunes / mail
# --------------------------------------------------
. "/home/Operaciones/Scripts/funciones_comunes.sh"

NOW=$(date +"%Y-%m-%d")

ruta="/home/Operaciones/Scripts/Expediciones/"
rutaIN="${ruta}in/"
rutaOUT="${ruta}out/"
LOGDIR="${ruta}logs"
LOGFILENAME="${LOGDIR}/${NOW}.log"

mkdir -p "$LOGDIR" "$rutaIN" "$rutaOUT"
echo "[${NOW} $(date '+%H:%M:%S')] INFO Inicio del proceso" >> "$LOGFILENAME"

informe="SessionMasInstallation$(date +"%d%m%Y").csv"
Resultado="Resultados$(date +"%d%m%Y").csv"

# --------------------------------------------------
# Endpoint SOAP
# --------------------------------------------------
ENDPOINT="http://10.100.6.23:80/mySIMWS/services/SelfCare.SelfCareHttpSoap12Endpoint"

# --------------------------------------------------
# Control de reintentos
# --------------------------------------------------
resultado=1
reintentos=1
max_reintentos=5

# Inicializar ficheros
: > "${rutaIN}${informe}"
: > "${rutaOUT}${Resultado}"
echo "itemNumber,msisdn,errorCode,errorDescription,operationDate" >> "${rutaOUT}${Resultado}"

# --------------------------------------------------
# 1) Query BigQuery
# --------------------------------------------------
while [ "$resultado" -ne 0 ] && [ "$reintentos" -le "$max_reintentos" ]
do
  echo "[${NOW} $(date '+%H:%M:%S')] INFO BQ intento ${reintentos}" >> "$LOGFILENAME"

  bq query --quiet --format=csv --use_legacy_sql=false --headless=true '
WITH EXPEDICIONES AS (
  SELECT DISTINCT
    EI.ITEMNUMBER,
    EI.SERIALNUMBER,
    EI.MOBILEOPERATORID,
    EI.MOBILEOPERATORNAME,
    EI.ACCOUNTEXPEDITIONID,
    EI.MSISDN,
    EI.CREATEDATE,
    EI.EXPEDITIONDATE,
    EI.TERMINALNANE,
    EI.ACTDATE,
    (SELECT STATUSNAME FROM `mm-operations-bigquery.OPERACIONES.EXP_STATUS` WHERE STATUSID = EI.STATUSID) AS ESTADO_EXPEDICION,
    EI.STATUSID AS STATUSID_EXPEDICION,
    (SELECT STATUSNAME FROM `mm-operations-bigquery.OPERACIONES.EXP_STATUS` WHERE STATUSID = ST.STATUSID) AS ESTADO_SUBSCRIPCION_TERMINAL,
    ST.STATUSID AS STATUSID_SUBSCRIPCION_TERMINAL,
    (SELECT STATUSNAME FROM `mm-operations-bigquery.OPERACIONES.EXP_STATUS` WHERE STATUSID = S.STATUSID) AS ESTADO_SUBSCRIPCION,
    S.STATUSID AS STATUSID_SUBSCRIPCION,
    FIRST_VALUE(L.ESTADO) OVER (PARTITION BY L.ITEMNUMBER ORDER BY L.fechaestado DESC) AS ESTADO_NETKIA,
    ST.ISFINANCED,
    EI.PRODUCTTYPEID,
    EI.PRODUCTTYPENAME,
    S.SUBSCRIPTIONID,
    ST.OFFERSEGMENTATION,
    EI.ERRORDESC,
    EI.RETRIES,
    (SELECT MAX(TIPO) FROM `mm-datamart-kd.TICKETING.orderbox_base_tickets` WHERE L.ITEMNUMBER = num_pedido_asociado) AS ORDERBOXTT,
    (SELECT MAX(ESTADO) FROM `mm-datamart-kd.LOGISTICS.netkia_orders_maslola`
      WHERE ITEMNUMBER = CAST(EI.ITEMNUMBER AS STRING)
        AND ESTADO = "Entregado"
        AND tecnologia != "Papelería"
    ) AS NETKIA_ENTREGADO
  FROM `mm-operations-bigquery.OPERACIONES.EXP_EXPEDITIONITEM` EI
  LEFT JOIN `mm-operations-bigquery.OPERACIONES.EXP_ACCOUNTEXPEDITION` AE ON AE.ACCOUNTEXPEDITIONID = EI.ACCOUNTEXPEDITIONID
  LEFT JOIN `mm-operations-bigquery.OPERACIONES.EXP_SUBSCRIPTIONTERMINAL` ST ON EI.ITEMNUMBER = ST.ITEMNUMBER
  LEFT JOIN `mm-operations-bigquery.OPERACIONES.EXP_SUBSCRIPTION` S ON ST.SUBSCRIPTIONID = S.SUBSCRIPTIONID
  LEFT JOIN `mm-datamart-kd.LOGISTICS.netkia_orders_maslola` L ON CAST(EI.ITEMNUMBER AS STRING) = L.ITEMNUMBER
  WHERE EI.STATUSID = 33
    AND EI.PRODUCTTYPENAME = "Article"
)
SELECT
  (
    IFNULL(CAST(ITEMNUMBER AS STRING), "") || "," ||
    IFNULL(CAST(MSISDN AS STRING), "") || "," ||
    IFNULL(CASE WHEN SERIALNUMBER LIKE "%;%" THEN SUBSTR(SERIALNUMBER, 1, INSTR(SERIALNUMBER, ";") - 1) ELSE SERIALNUMBER END, "") || "," ||
    IFNULL(CAST(MOBILEOPERATORID AS STRING), "") || "," ||
    CASE WHEN MOBILEOPERATORID = 2 THEN "ope" ELSE IFNULL(MOBILEOPERATORNAME, "") END || "," ||
    CASE WHEN MOBILEOPERATORID = 2 THEN "ope" ELSE IFNULL(MOBILEOPERATORNAME, "") END || "," ||
    IFNULL(CAST(PRODUCTTYPEID AS STRING), "")
  ) AS resultado_exp
FROM EXPEDICIONES
WHERE NETKIA_ENTREGADO = "Entregado"
  AND ORDERBOXTT IS NULL
  AND ESTADO_SUBSCRIPCION_TERMINAL = "LIBRE"
ORDER BY CREATEDATE
' > "${rutaIN}${informe}" 2>> "$LOGFILENAME"

  if [ ! -s "${rutaIN}${informe}" ]; then
    resultado=1
    echo "[${NOW} $(date '+%H:%M:%S')] WARN CSV vacío" >> "$LOGFILENAME"
    sleep 10
  else
    resultado=0
  fi

  reintentos=$((reintentos+1))
done

if [ "$resultado" -ne 0 ]; then
  echo "[${NOW} $(date '+%H:%M:%S')] ERROR No se pudo obtener CSV de BQ" >> "$LOGFILENAME"
  exit 1
fi

# --------------------------------------------------
# 2) Procesar CSV y llamar WS SOAP
# --------------------------------------------------
tail -n +2 "${rutaIN}${informe}" | while IFS= read -r resultado_exp
do
  # Limpiar comillas, retornos de carro y espacios
  resultado_exp=$(echo "$resultado_exp" | tr -d '"\r' | xargs)

  # Saltar líneas vacías
  [ -z "$resultado_exp" ] && continue

  IFS=',' read -r -a strarr <<< "$resultado_exp"

  itemNumber="${strarr[0]:-}"
  msisdn="${strarr[1]:-}"
  imei="${strarr[2]:-}"
  operatorUser="${strarr[4]:-}"
  operatorPass="${strarr[5]:-}"
  productType="${strarr[6]:-}"

  echo "[${NOW} $(date '+%H:%M:%S')] Processing itemNumber $itemNumber - msisdn $msisdn - imei $imei" >> "$LOGFILENAME"

  salida=$(curl --silent \
       --data @- \
       --header 'Accept-Encoding: gzip,deflate' \
       --header 'Content-Type: application/soap+xml;charset=UTF-8;action="urn:deliveryNotification"' \
       --user-agent "" \
       "${ENDPOINT}" <<EOF | xmllint --format - 2>/dev/null
<?xml version="1.0" encoding="utf-8"?>
<soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope" xmlns:ws="http://ws" xmlns:xsd="http://util.ws/xsd">
   <soap:Header/>
   <soap:Body>
      <ws:deliveryNotification>
         <ws:username>${operatorUser}</ws:username>
         <ws:password>${operatorPass}</ws:password>
         <ws:listOfExpeditionItem>
            <xsd:imei>${imei}</xsd:imei>
            <xsd:itemNumber>${itemNumber}</xsd:itemNumber>
            <xsd:msisdn>${msisdn}</xsd:msisdn>
            <xsd:productType>${productType}</xsd:productType>
         </ws:listOfExpeditionItem>
      </ws:deliveryNotification>
   </soap:Body>
</soap:Envelope>
EOF
)

  errorCode=$(echo "$salida" | grep "errorCode" | sed 's/^.*<ax....:errorCode>//;s/<.*$//' | xargs)
  errorDescription=$(echo "$salida" | grep "errorDescription" | sed 's/^.*<ax....:errorDescription>//;s/<.*$//' | xargs)
  operationDate=$(echo "$salida" | grep "operationDate" | sed 's/^.*<ax....:operationDate>//;s/<.*$//' | xargs)

  echo "${itemNumber}, ${msisdn}, ${errorCode}, ${errorDescription}, ${operationDate}" >> "$LOGFILENAME"
  echo "${itemNumber},${msisdn},${errorCode},${errorDescription},${operationDate}" >> "${rutaOUT}${Resultado}"

done

# --------------------------------------------------
# 3) Enviar correo
# --------------------------------------------------
sendEmail \
  -f Alarmas_OP@masmovil.com \
  -t "enrique.teran@masorange.es" \
  -s "$smtp_server" \
  -xu "$mailuser" \
  -xp "$mailpass" \
  -u "Resultado Alineamiento Expediciones" \
  -m "Este es el resultado de la ejecucion" \
  -a "${rutaOUT}${Resultado}"

echo "[${NOW} $(date '+%H:%M:%S')] INFO Fin del proceso" >> "$LOGFILENAME"
exit 0
