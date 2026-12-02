const fs = require('node:fs')
const path = require('node:path')

const pid = Number(process.env.STATE_pid)
if (!Number.isSafeInteger(pid) || pid <= 1) throw new Error('Missing disk sampler PID')
try {
  process.kill(pid, 'SIGTERM')
} catch (error) {
  if (error.code !== 'ESRCH') throw error
  console.log('::warning::Disk sampler exited early. The readings cover only part of the job.')
}
const output = path.join(process.env.RUNNER_TEMP, 'integration-root-disk.tsv')
const { bavail, bsize } = fs.statfsSync('/', { bigint: true })
fs.appendFileSync(output, Date.now() + '\t' + (bavail * bsize) + '\n')
console.log('Sample time (Unix ms) and root available bytes')
process.stdout.write(fs.readFileSync(output))
