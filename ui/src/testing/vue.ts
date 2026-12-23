// Lets a unit test import a single-file component and render it to HTML, with what Vue ships
// (compiler-sfc, server-renderer): no browser, no further dependency. Styles are left out.
import { plugin } from 'bun'
import { compileScript, parse } from 'vue/compiler-sfc'
import { createSSRApp, type Component } from 'vue'
import { renderToString } from 'vue/server-renderer'

plugin({
  name: 'vue',
  setup(build) {
    build.onLoad({ filter: /\.vue$/ }, async ({ path }) => {
      const { descriptor } = parse(await Bun.file(path).text(), { filename: path })
      const { content } = compileScript(descriptor, { id: path, inlineTemplate: true, templateOptions: { ssr: true, ssrCssVars: [] } })
      return { contents: content, loader: 'ts' }
    })
  },
})

/** The component's HTML for props, without the comments the renderer marks its branches with. */
export async function render(component: Component, props: Record<string, unknown>): Promise<string> {
  return (await renderToString(createSSRApp(component, props))).replaceAll(/<!--.*?-->/g, '')
}
