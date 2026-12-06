import {defineConfig} from '@playwright/test'
export default defineConfig({
  testDir:'./tests', workers:1, timeout:45000,
  use:{baseURL:process.env.HYDRA_URL??'http://127.0.0.1:18000',channel:process.env.HYDRA_BROWSER??'msedge',headless:true,viewport:{width:1400,height:900}},
  outputDir:'../.runtime/browser-results'
})
