// Baseline of individually reproduced recovery failures, indexed by generated cell name.
export const v2Failures = new Map<string, string>()
for (const cell of `peer recovery buffered move after move / depart
peer recovery buffered move before move / depart
peer recovery buffered rename after move / depart
peer recovery buffered rename before move / depart
peer recovery streamed move after allocation / depart
peer recovery streamed move after move / depart
peer recovery streamed move after append / depart
peer recovery streamed move before move / depart
peer recovery streamed rename after move / depart
peer recovery streamed rename before move / depart`.split('\n'))
  v2Failures.set(cell, 'not settled / departure retry remains')
