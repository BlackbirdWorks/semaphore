'use strict';

// The extras suite waits up to 30 seconds (extras/js/helper.js) for what a test publishes or sends: the timeout of a
// test is above that wait, so the wait ends with its own message and not with a timeout of jest.
module.exports = {
  testEnvironment: 'node',
  testTimeout: 90000,
};
