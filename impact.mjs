// Input describes one topic. Each consumer lists required fields only.
export function impact({topic,owner,before,after,consumers}) {
  for (const value of [topic,owner]) {
    if (typeof value !== 'string' || !value.trim()) throw TypeError('Identificação ausente');
  }
  function record(obj) {
    if (!obj || typeof obj !== 'object' || Array.isArray(obj) || !Object.keys(obj).length)
      throw TypeError('Registro vazio ou inválido');
    return Object.entries(obj);
  }
  function fields(obj) {
    const entries = record(obj);
    if (entries.some(([,v]) => !['number','boolean','string'].includes(v))) throw TypeError('Tipo inválido');
    return entries;
  }
  fields(before);
  const incompatible = (schema,key,type) => !Object.hasOwn(schema,key) || schema[key] !== type;
  const issues = [];
  for (const [key,type] of fields(after)) {
    if (incompatible(before,key,type)) issues.push({code:'HISTORY_INCOMPATIBLE',key,team:owner});
  }
  for (const [team,requirements] of record(consumers)) {
    if (!team.trim()) throw TypeError('Equipe ausente');
    for (const [key,type] of fields(requirements)) {
      if (incompatible(before,key,type)) issues.push({code:'BASELINE_INVALID',key,team});
      if (incompatible(after,key,type)) issues.push({code:'CONSUMER_BREAK',key,team});
    }
  }
  return {topic,owner,issues};
}
