import { expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { stageFields, stageLabels } from './stages'

// The API document the client is generated from (openapi.yaml: JSON after its comment lines): the
// server's names, read here so the test fails the moment the server names a stage or a stage field
// the UI does not.
const text = readFileSync(resolve(import.meta.dirname, '../../../openapi.yaml'), 'utf8')
const document = JSON.parse(text.split('\n').filter((line) => !line.startsWith('#')).join('\n')) as {
  components: { schemas: { Stage: { enum: string[] }; RunStages: { properties: Record<string, unknown> } } }
}

test('the Run page names every stage the server names, and no other', () => {
  expect(Object.keys(stageLabels).sort()).toEqual([...document.components.schemas.Stage.enum].sort())
})

test('every field of a run\'s stages is a boundary or a size the page knows', () => {
  expect(Object.keys(stageFields).sort()).toEqual(Object.keys(document.components.schemas.RunStages.properties).sort())
})
