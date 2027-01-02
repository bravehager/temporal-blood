// A shop as in mistakes/shop.py: it charges, waits an hour and ships.
const { proxyActivities, sleep } = require('@temporalio/workflow');

const { charge, chargeWithoutKey, ship } = proxyActivities({ startToCloseTimeout: '10 seconds' });

exports.right = async function right(order) {
  await charge(order);
  await sleep('1 hour');
  await ship(order);
  return 'shipped';
};

exports.chargesTwice = async function chargesTwice(order) {
  await chargeWithoutKey(order); // another attempt charges again
  await sleep('1 hour');
  await ship(order);
  return 'shipped';
};
