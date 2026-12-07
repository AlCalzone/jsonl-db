import { defineConfig } from "vitest/config";

export default defineConfig({
	test: {
		coverage: {
			provider: "istanbul",
		},
		poolOptions: {
			forks: {
				// The memory tests trigger the garbage collection with gc()
				execArgv: ["--expose-gc"],
			},
		},
	},
});
