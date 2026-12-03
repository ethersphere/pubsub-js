import { defineConfig } from 'vite'

export default defineConfig(({ mode }) =>
  mode === 'node'
    ? {
        ssr: { noExternal: true, target: 'node' },
        build: {
          target: 'node22',
          ssr: 'src/index.ts',
          emptyOutDir: false,
          license: { fileName: 'THIRD_PARTY_LICENSES.node.md' },
          rolldownOptions: {
            output: {
              entryFileNames: 'node.js',
              comments: { jsdoc: false },
              minify: { compress: true, mangle: true, codegen: false },
            },
          },
        },
      }
    : {
        build: {
          target: 'es2022',
          lib: { entry: 'src/index.ts', formats: ['es'], fileName: 'index' },
          license: { fileName: 'THIRD_PARTY_LICENSES.md' },
        },
      },
)
