import { expect, it, vi } from 'vitest'
import { caseKey, validatePath } from '../src/paths.js'

it('validates 33k ordinary ASCII paths without encoding their path segments', () => {
  const encode = vi.spyOn(TextEncoder.prototype, 'encode')
  try {
    for (let i = 0; i < 33_000; i++) validatePath(`notes/${String(i).padStart(5, '0')}.md`)
    expect(encode).not.toHaveBeenCalled()
  } finally {
    encode.mockRestore()
  }
})

it('folds 33k ASCII case keys without Unicode normalization', () => {
  const normalize = vi.spyOn(String.prototype, 'normalize')
  try {
    for (let i = 0; i < 33_000; i++)
      expect(caseKey(`Notes/${String(i).padStart(5, '0')}.MD`)).toBe(
        `notes/${String(i).padStart(5, '0')}.md`
      )
    expect(normalize).not.toHaveBeenCalled()
  } finally {
    normalize.mockRestore()
  }
})
