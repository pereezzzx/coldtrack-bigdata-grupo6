// =====================================================================================
// ColdTrack · MongoDB Atlas (sección 3 de la memoria) · AE03 grupo 6 · Autor: Pablo Pérez Domínguez
// Se ejecuta por bloques, de uno en uno, en la consola mongosh de Compass conectada al clúster, después de
// importar lecturas_recientes.json, eventos_app.json y provincias.json en la base coldtrack (ADD DATA > Import JSON).
// El instante de la consulta es la última lectura de la muestra, 25/11/2026 23:59:45 UTC; en producción sería new Date().
// =====================================================================================
use coldtrack


// ---------------------------------------------------------------- 0 · comprobación
db.getCollectionNames().sort();
db.lecturas_recientes.countDocuments();
db.eventos_app.countDocuments();
db.provincias.countDocuments();


// ---------------------------------------------------------------- 1 · validador de la colección principal
db.runCommand({
  collMod: "lecturas_recientes",
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["sensor_id", "dispositivo", "inicio", "fin", "n", "resumen", "lecturas"],
      properties: {
        sensor_id:   { bsonType: "string", pattern: "^S-(CAM|CMR)-[0-9]{3}$" },
        dispositivo: { bsonType: "object", required: ["tipo", "id"],
                       properties: { tipo: { enum: ["camion", "camara"] }, id: { bsonType: "string" } } },
        inicio:      { bsonType: "date" },
        fin:         { bsonType: "date" },
        n:           { bsonType: ["int", "long"], minimum: 1, maximum: 60 },
        carga:       { bsonType: ["object", "null"] },
        resumen:     { bsonType: "object", required: ["t_min", "t_max"],
                       properties: { t_min: { bsonType: ["double", "int"], minimum: -40, maximum: 40 },
                                     t_max: { bsonType: ["double", "int"], minimum: -40, maximum: 40 } } },
        lecturas:    { bsonType: "array" }
      }
    }
  },
  validationLevel: "strict",
  validationAction: "error"
});

// un documento con una lectura de error del sensor (999 °C): el validador lo rechaza y errInfo dice qué regla falla
try { db.lecturas_recientes.insertOne({
  sensor_id: "S-CAM-001", dispositivo: { tipo: "camion", id: "CAM-001" },
  inicio: ISODate("2026-11-26T00:00:00Z"), fin: ISODate("2026-11-26T00:14:45Z"), n: 1, carga: null,
  resumen: { t_min: 4.1, t_max: 999.0 },
  lecturas: [ { ts: ISODate("2026-11-26T00:00:00Z"), t: 999.0, puerta: false } ]
}) } catch (e) { e.errInfo.details.schemaRulesNotSatisfied[0].propertiesNotSatisfied[0].details[0].propertiesNotSatisfied[0].details };


// ---------------------------------------------------------------- 2 · pipeline 1 (P5): alertas con carga activa en los últimos 5 minutos
// (23:59:45 - 5 min = 23:54:45; "sube" es la subida de ≥ 2 °C sobre la lectura anterior con la carga por encima de su rango, calculada al cargar)
db.lecturas_recientes.aggregate([
  { $match: { fin: { $gt: ISODate("2026-11-25T23:54:45Z") }, carga: { $ne: null } } },
  { $unwind: "$lecturas" },
  { $match: { "lecturas.ts": { $gt: ISODate("2026-11-25T23:54:45Z") } } },
  { $addFields: { hora: { $dateToString: { date: "$lecturas.ts", format: "%H" } } } },
  { $match: { $or: [
      { "lecturas.sube": true },
      { "dispositivo.tipo": "camion", "lecturas.puerta": true, "lecturas.v": { $gt: 0 } },
      { "dispositivo.tipo": "camara", "lecturas.puerta": true,
        $or: [ { hora: { $gte: "22" } }, { hora: { $lt: "06" } } ] } ] } },
  { $addFields: { alerta: { $cond: [ { $eq: ["$lecturas.sube", true] },
      "subida brusca de temperatura",
      { $cond: [ { $eq: ["$dispositivo.tipo", "camion"] },
                 "puerta abierta en marcha", "puerta abierta fuera de turno" ] } ] } } },
  { $group: { _id: { dispositivo: "$dispositivo.id", alerta: "$alerta" },
      tipo: { $first: "$dispositivo.tipo" }, carga: { $first: "$carga.referencia" },
      tipo_carga: { $first: "$carga.tipo_carga" },
      desde: { $min: "$lecturas.ts" }, hasta: { $max: "$lecturas.ts" },
      lecturas: { $sum: 1 }, t_max: { $max: "$lecturas.t" },
      salto_max: { $max: "$lecturas.dt" } } },
  { $project: { _id: 0, dispositivo: "$_id.dispositivo", alerta: "$_id.alerta",
      tipo: 1, carga: 1, tipo_carga: 1,
      desde: { $dateToString: { date: "$desde", format: "%H:%M:%S" } },
      hasta: { $dateToString: { date: "$hasta", format: "%H:%M:%S" } },
      lecturas: 1, t_max: 1, salto_max: { $round: ["$salto_max", 2] } } },
  { $sort: { desde: 1, dispositivo: 1 } }
]);


// ---------------------------------------------------------------- 3 · pipeline 2 (P4 en la app): embudo cotización -> pago por ruta, última semana
db.eventos_app.aggregate([
  { $match: { evento: { $in: ["cotizacion", "pago_completado"] },
              ts: { $gte: ISODate("2026-11-19T00:00:00Z") } } },
  { $group: { _id: { sesion: "$sesion", o: "$ruta.origen", d: "$ruta.destino" },
      cotiza: { $max: { $cond: [ { $eq: ["$evento", "cotizacion"] }, 1, 0 ] } },
      paga: { $max: { $cond: [ { $eq: ["$evento", "pago_completado"] }, 1, 0 ] } },
      precio: { $avg: "$cotizacion.precio_eur" } } },
  { $match: { cotiza: 1 } },
  { $group: { _id: { o: "$_id.o", d: "$_id.d" }, cotizaciones: { $sum: 1 },
      pagos: { $sum: "$paga" }, conversion: { $avg: "$paga" },
      precio_medio: { $avg: "$precio" } } },
  { $match: { cotizaciones: { $gte: 50 } } },
  { $sort: { conversion: 1, cotizaciones: -1 } },
  { $limit: 10 },
  { $lookup: { from: "provincias", localField: "_id.o", foreignField: "_id", as: "po" } },
  { $lookup: { from: "provincias", localField: "_id.d", foreignField: "_id", as: "pd" } },
  { $unwind: "$po" },
  { $unwind: "$pd" },
  { $project: { _id: 0, ruta: { $concat: ["$po.nombre", " - ", "$pd.nombre"] },
      cotizaciones: 1, pagos: 1,
      conversion_pct: { $round: [ { $multiply: ["$conversion", 100] }, 2 ] },
      precio_medio: { $round: ["$precio_medio", 2] } } }
]);


// ---------------------------------------------------------------- 4 · índice para la consulta de P5, con explain antes y después
// (si se repite el script: db.lecturas_recientes.dropIndex("fin_desc") antes de empezar)
db.lecturas_recientes.getIndexes();
db.lecturas_recientes.find(
  { fin: { $gt: ISODate("2026-11-25T23:54:45Z") }, carga: { $ne: null } }
).explain("executionStats").executionStats.totalDocsExamined;
db.lecturas_recientes.find(
  { fin: { $gt: ISODate("2026-11-25T23:54:45Z") }, carga: { $ne: null } }
).explain("executionStats").queryPlanner.winningPlan;
db.lecturas_recientes.createIndex({ fin: -1 }, { name: "fin_desc" });
db.lecturas_recientes.find(
  { fin: { $gt: ISODate("2026-11-25T23:54:45Z") }, carga: { $ne: null } }
).explain("executionStats").executionStats.totalDocsExamined;
db.lecturas_recientes.find(
  { fin: { $gt: ISODate("2026-11-25T23:54:45Z") }, carga: { $ne: null } }
).explain("executionStats").queryPlanner.winningPlan;
