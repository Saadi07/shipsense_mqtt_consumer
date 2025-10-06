/* eslint-disable no-extend-native */
/* eslint-disable no-caller */

Object.defineProperty(Error.prototype, "toJSON", {
    value: function () {
        const alt = {};

        Object.getOwnPropertyNames(this).forEach(function (key) {
            alt[key] = this[key];
        }, this);

        return alt;
    },
    configurable: true,
    writable: true
});

Object.defineProperty(Array.prototype, "chunk", {
    value: function (n) {
        return Array.from(Array(Math.ceil(this.length / n)), (_, i) => this.slice(i * n, i * n + n));
    }
});

Object.defineProperty(Array.prototype, "chunkInefficient", {
    value: function (chunkSize) {
        const array = this;
        return [].concat.apply([],
            array.map(function (elem, i) {
                return i % chunkSize ? [] : [array.slice(i, i + chunkSize)];
            })
        );
    }
});

Date.prototype.addHours = function (h) {
    this.setTime(this.getTime() + (h * 60 * 60 * 1000));
    return this;
};
Object.defineProperty(global, "__stack", {
    get: function () {
        const orig = Error.prepareStackTrace;
        Error.prepareStackTrace = function (_, stack) { return stack; };
        const error = new Error();
        Error.captureStackTrace(error, arguments.callee);
        const stack = error.stack;
        Error.prepareStackTrace = orig;
        return stack;
    }
});

Object.defineProperty(global, "__line", {
    get: function (num) {
        return __stack[num || 1].getLineNumber();
    }
});

Object.defineProperty(global, "__file", {
    get: function (num) {
        const filePieces = __stack[num || 1].getFileName().split(/[\\/]/).slice(-1)[0].split(".");
        return filePieces.slice(0, filePieces.length - 1).join(".");
    }
});

Object.defineProperty(global, "__ext", {
    get: function (num) {
        return __stack[num || 1].getFileName().split(".").slice(-1)[0];
    }
});

Object.defineProperty(global, "__func", {
    get: function () {
        return arguments.callee.caller ? arguments.callee.caller.name : "global";
    }
});

Object.defineProperty(global, "__base", {
    get: function () {
        return process.cwd();
    }
});

Object.defineProperty(global, "__fili", {
    get: function (num) {
        let filid = ":";
        if (typeof global.__filid !== "undefined" && global.__filid) {
            filid = global.__filid;
        }

        return __stack[num || 1].getFileName() + filid + __stack[num || 1].getLineNumber();
    }
});
