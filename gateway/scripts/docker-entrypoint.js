// `migrate` applies pending migrations and exits (one-shot compose service); default starts the API.
require('reflect-metadata');
const { migrateUp } = require('./dist/infrastructure/db/migrate');

migrateUp(process.env.DATABASE_URL, console.log)
  .then((applied) => {
    console.log(`Migrations applied: ${applied.length}`);
    if (process.argv[2] === 'migrate') process.exit(0);
    require('./dist/main');
  })
  .catch((error) => {
    console.error(error);
    process.exit(1);
  });
