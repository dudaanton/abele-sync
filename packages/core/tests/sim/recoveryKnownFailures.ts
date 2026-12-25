// Baseline of individually reproduced recovery failures, indexed by generated cell name.
export const v2Failures = new Map<string, string>()
for (const cell of `peer recovery buffered move after install / complete
peer recovery buffered move after install / move on
peer recovery buffered move after install / update
peer recovery buffered move before install / complete
peer recovery buffered move before install / move on
peer recovery buffered move before install / update
peer recovery streamed move after install / complete
peer recovery streamed move after install / move on
peer recovery streamed move after install / update
peer recovery streamed move before install / complete
peer recovery streamed move before install / move on
peer recovery streamed move before install / update`.split('\n'))
  v2Failures.set(cell, 'fixture precondition / peer installation blocked')
for (const cell of `peer recovery buffered move after install / delete
peer recovery buffered move after install / depart
peer recovery buffered move before install / delete
peer recovery buffered move before install / depart
peer recovery buffered removal before capture / complete
peer recovery buffered removal before capture / delete
peer recovery buffered removal before capture / depart
peer recovery streamed move after install / delete
peer recovery streamed move after install / depart
peer recovery streamed move before install / delete
peer recovery streamed move before install / depart
peer recovery streamed removal before capture / complete
peer recovery streamed removal before capture / delete`.split('\n'))
  v2Failures.set(cell, 'fixture precondition / peer removal blocked')
for (const cell of `peer recovery buffered move after move / depart
peer recovery buffered move before move / depart
peer recovery buffered rename after move / depart
peer recovery buffered rename before move / depart
peer recovery streamed move after allocation / depart
peer recovery streamed move after move / depart
peer recovery streamed move after append / depart
peer recovery streamed move before move / depart
peer recovery streamed removal before capture / depart
peer recovery streamed rename after move / depart
peer recovery streamed rename before move / depart`.split('\n'))
  v2Failures.set(cell, 'not settled / departure retry remains')
