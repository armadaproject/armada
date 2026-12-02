const fs = require('node:fs')
const path = require('node:path')
const { spawn } = require('node:child_process')

const output = path.join(process.env.RUNNER_TEMP, 'integration-root-disk.tsv')
function sample() {
  const { bavail, bsize } = fs.statfsSync('/', { bigint: true })
  fs.appendFileSync(output, Date.now() + '\t' + (bavail * bsize) + '\n')
}

if (process.argv[2] === 'sample') {
  setInterval(sample, 1000)
} else {
  fs.writeFileSync(output, '', { flag: 'wx' })
  sample()
  const child = spawn(process.execPath, [__filename, 'sample'], {
    detached: true,
    stdio: 'ignore',
  })
  fs.appendFileSync(process.env.GITHUB_STATE, 'pid=' + child.pid + '\n')
  child.unref()
}
