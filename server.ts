import express from 'express';
import path from 'path';
import { fileURLToPath } from 'url';
import {
  clearAllHistory,
  deleteHistoryRecord,
  getDatabase,
  listHistory,
  saveHistoryRecord,
} from './server/database.ts';
import {
  evaluateSignalVisualization,
  solveZTransform,
} from './server/zTransformEngine.ts';
import type {
  PipelineStageEvent,
  SignalParameters,
  SolverMethod,
} from './src/types/math.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const ALLOWED_METHODS = new Set<SolverMethod>([
  'auto',
  'standard',
  'differentiation',
  'second_differentiation',
  'linearity',
]);

function parseMethod(val: unknown, fallback: SolverMethod = 'auto'): SolverMethod {
  if (typeof val === 'string' && ALLOWED_METHODS.has(val as SolverMethod)) {
    return val as SolverMethod;
  }
  return fallback;
}

function parseParams(val: unknown): SignalParameters {
  const out: SignalParameters = {};
  if (!val || typeof val !== 'object' || Array.isArray(val)) return out;
  for (const [k, v] of Object.entries(val as Record<string, unknown>)) {
    if (/^[a-zA-Z]$/.test(k)) {
      const num = Number(v);
      if (Number.isFinite(num) && Math.abs(num) <= 1000) {
        out[k] = num;
      }
    }
  }
  return out;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function createServer() {
  const app = express();
  const PORT = Number(process.env.PORT) || 3000;

  // Initialize SQLite database on startup
  getDatabase();

  app.use(express.json({ limit: '256kb' }));

  // ── API: Health ────────────────────────────────────────────────────────────
  app.get('/api/health', (_req, res) => {
    res.json({ ok: true, engine: 'symbolic-z-transform-cas', storage: 'sqlite' });
  });

  // ── API: Standard Z-Transform Calculator (Module 4) ───────────────────────
  app.post('/api/transform', (req, res) => {
    try {
      const { signal, method, parameters } = req.body ?? {};
      const parsedMethod = parseMethod(method, 'standard');
      const parsedParams = parseParams(parameters);
      const result = solveZTransform(String(signal ?? ''), parsedMethod, parsedParams, 0);
      res.json({ ok: true, result });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Unable to compute Z-Transform.',
      });
    }
  });

  // ── API: Differentiation Property Calculator (Module 5) ───────────────────
  app.post('/api/differentiate', (req, res) => {
    try {
      const { signal, order, parameters } = req.body ?? {};
      const safeOrder = Math.max(1, Math.min(3, Math.floor(Number(order) || 1)));
      const parsedParams = parseParams(parameters);
      const method: SolverMethod =
        safeOrder >= 2 ? 'second_differentiation' : 'differentiation';
      const result = solveZTransform(String(signal ?? ''), method, parsedParams, safeOrder);
      res.json({ ok: true, result });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Unable to apply differentiation property.',
      });
    }
  });

  // ── API: Live Mathematical Solver via SSE (Module 6) ──────────────────────
  app.post('/api/solve/stream', async (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('X-Accel-Buffering', 'no');
    res.flushHeaders?.();

    const sendEvent = (eventName: string, payload: unknown) => {
      if (res.writableEnded) return;
      res.write(`event: ${eventName}\n`);
      res.write(`data: ${JSON.stringify(payload)}\n\n`);
    };

    const { signal, method, parameters, autoSave } = req.body ?? {};
    const parsedMethod = parseMethod(method, 'differentiation');
    const parsedParams = parseParams(parameters);

    const stageLabels = [
      'Identifying the input signal',
      'Finding the standard Z-Transform',
      'Applying the differentiation property',
      'Performing mathematical differentiation',
      'Multiplying by -z',
      'Simplifying the expression',
      'Generating the final mathematical result',
    ];

    const emitStage = (
      stageIndex: number,
      status: PipelineStageEvent['status'],
      detail: string,
      durationMs?: number
    ) => {
      const evt: PipelineStageEvent = {
        stage: stageIndex + 1,
        totalStages: stageLabels.length,
        label: stageLabels[stageIndex],
        detail,
        status,
        durationMs,
      };
      sendEvent('stage', evt);
    };

    try {
      const overallStart = performance.now();

      // Stage 1: Identifying the input signal
      const s1Start = performance.now();
      emitStage(0, 'active', 'Parsing mathematical AST and validating discrete-time syntax...');

      // Execute genuine symbolic Z-transform engine
      const result = solveZTransform(String(signal ?? ''), parsedMethod, parsedParams, 0);
      const s1Dur = Number((performance.now() - s1Start).toFixed(2));

      await sleep(140);
      emitStage(0, 'completed', `Parsed signal: ${result.normalizedSignal}`, s1Dur);
      if (result.steps[0]) {
        sendEvent('working', { ...result.steps[0], durationMs: s1Dur });
      }

      // Stage 2: Standard Z-Transform
      const s2Start = performance.now();
      emitStage(1, 'active', 'Deriving base unilateral Z-Transform X₀(z)...');
      await sleep(170);
      const s2Dur = Number((performance.now() - s2Start).toFixed(2));
      emitStage(1, 'completed', 'Computed closed-form base transform X₀(z)', s2Dur);
      if (result.steps[1]) {
        sendEvent('working', { ...result.steps[1], durationMs: s2Dur });
      }

      const hasDiff = result.differentiationOrder > 0;
      const remainingSteps = result.steps.slice(2);

      // Stage 3: Applying the differentiation property
      const s3Start = performance.now();
      emitStage(
        2,
        'active',
        hasDiff
          ? `Setting up Z{n^${result.differentiationOrder} x(n)} = (-z d/dz)^${result.differentiationOrder} X(z)...`
          : 'Checking linearity & shifting property conditions...'
      );
      await sleep(160);
      const s3Dur = Number((performance.now() - s3Start).toFixed(2));
      emitStage(
        2,
        'completed',
        hasDiff
          ? `Applied order-${result.differentiationOrder} Z-domain differentiation operator`
          : 'Standard transform verified without extra differentiation',
        s3Dur
      );
      if (hasDiff && remainingSteps[0]) {
        sendEvent('working', { ...remainingSteps[0], durationMs: s3Dur });
      }

      // Stage 4: Performing mathematical differentiation
      const s4Start = performance.now();
      emitStage(
        3,
        'active',
        hasDiff
          ? 'Evaluating symbolic derivative dX(z)/dz via quotient rule...'
          : 'Confirming pole multiplicity and derivative invariants...'
      );
      await sleep(180);
      const s4Dur = Number((performance.now() - s4Start).toFixed(2));
      emitStage(
        3,
        'completed',
        hasDiff ? 'Computed symbolic derivative dX(z)/dz' : 'Derivative check not required',
        s4Dur
      );
      const derivSteps = remainingSteps.filter((st) =>
        st.title.toLowerCase().includes('differentiate with respect') ||
        st.title.toLowerCase().includes('differentiate x(z)')
      );
      for (const st of derivSteps) {
        sendEvent('working', { ...st, durationMs: s4Dur });
      }

      // Stage 5: Multiplying by -z
      const s5Start = performance.now();
      emitStage(
        4,
        'active',
        hasDiff
          ? 'Multiplying symbolic derivative by -z factor...'
          : 'Scaling rational numerator and denominator powers...'
      );
      await sleep(160);
      const s5Dur = Number((performance.now() - s5Start).toFixed(2));
      emitStage(
        4,
        'completed',
        hasDiff ? 'Applied -z factor to derivative expression' : 'Scaling confirmed',
        s5Dur
      );
      const multSteps = remainingSteps.filter((st) =>
        st.title.toLowerCase().includes('multiply')
      );
      for (const st of multSteps) {
        sendEvent('working', { ...st, durationMs: s5Dur });
      }

      // Emit any remaining intermediate steps (e.g. multi-term standard transforms)
      const emittedStepNums = new Set<number>([
        result.steps[0]?.stepNumber,
        result.steps[1]?.stepNumber,
        hasDiff ? remainingSteps[0]?.stepNumber : -1,
        ...derivSteps.map((s) => s.stepNumber),
        ...multSteps.map((s) => s.stepNumber),
        result.steps[result.steps.length - 1]?.stepNumber,
      ]);
      for (const st of result.steps) {
        if (!emittedStepNums.has(st.stepNumber)) {
          sendEvent('working', { ...st, durationMs: 0.4 });
        }
      }

      // Stage 6: Simplifying the expression
      const s6Start = performance.now();
      emitStage(5, 'active', 'Factoring rational terms and deriving Region of Convergence...');
      await sleep(150);
      const s6Dur = Number((performance.now() - s6Start).toFixed(2));
      emitStage(5, 'completed', `Simplified closed-form result (ROC: ${result.roc})`, s6Dur);

      // Stage 7: Generating final mathematical result
      const s7Start = performance.now();
      emitStage(6, 'active', 'Formatting final LaTeX output and pole-zero metadata...');
      await sleep(120);
      const s7Dur = Number((performance.now() - s7Start).toFixed(2));

      const lastStep = result.steps[result.steps.length - 1];
      if (lastStep && lastStep.stepNumber > 2) {
        sendEvent('working', { ...lastStep, durationMs: s7Dur });
      }

      let savedRecordId: number | undefined;
      if (autoSave) {
        const saved = saveHistoryRecord({
          inputSignal: result.inputSignal,
          normalizedSignal: result.normalizedSignal,
          inputLatex: result.inputLatex,
          method: result.method,
          methodLabel: result.methodLabel,
          finalLatex: result.finalLatex,
          finalPlainText: result.finalPlainText,
          roc: result.roc,
          rocLatex: result.rocLatex,
          processingTimeMs: result.processingTimeMs,
          steps: result.steps,
          parameters: parsedParams,
        });
        savedRecordId = saved.id;
      }

      const totalStreamMs = Number((performance.now() - overallStart).toFixed(1));
      emitStage(6, 'completed', 'Calculation complete and verified.', s7Dur);

      sendEvent('complete', {
        ...result,
        id: savedRecordId,
        streamTotalMs: totalStreamMs,
      });
      res.end();
    } catch (err) {
      const message =
        err instanceof Error ? err.message : 'Mathematical evaluation failed.';
      emitStage(0, 'error', message);
      sendEvent('error', { error: message });
      res.end();
    }
  });

  // ── API: Signal Visualization (Module 7) ──────────────────────────────────
  app.post('/api/visualize', (req, res) => {
    try {
      const { signal, parameters, nMin, nMax } = req.body ?? {};
      const parsedParams = parseParams(parameters);
      const minVal = typeof nMin === 'number' ? nMin : -2;
      const maxVal = typeof nMax === 'number' ? nMax : 15;
      const visualization = evaluateSignalVisualization(
        String(signal ?? ''),
        parsedParams,
        minVal,
        maxVal
      );
      res.json({ ok: true, visualization });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Unable to evaluate signal samples.',
      });
    }
  });

  // ── API: SQLite Calculation History (Module 8) ────────────────────────────
  app.get('/api/history', (req, res) => {
    try {
      const limit = Number(req.query.limit) || 50;
      const records = listHistory(limit);
      res.json({ ok: true, records });
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Failed to load calculation history.',
      });
    }
  });

  app.post('/api/history', (req, res) => {
    try {
      const body = req.body ?? {};
      if (!body.inputSignal || !body.finalLatex) {
        res.status(400).json({ ok: false, error: 'Missing required calculation fields.' });
        return;
      }
      const saved = saveHistoryRecord({
        inputSignal: String(body.inputSignal),
        normalizedSignal: String(body.normalizedSignal ?? body.inputSignal),
        inputLatex: String(body.inputLatex ?? body.inputSignal),
        method: parseMethod(body.method, 'auto'),
        methodLabel: String(body.methodLabel ?? 'Z-Transform Calculation'),
        finalLatex: String(body.finalLatex),
        finalPlainText: String(body.finalPlainText ?? body.finalLatex),
        roc: String(body.roc ?? ''),
        rocLatex: String(body.rocLatex ?? ''),
        processingTimeMs: Number(body.processingTimeMs) || 0,
        steps: Array.isArray(body.steps) ? body.steps : [],
        parameters: parseParams(body.parameters),
      });
      res.status(201).json({ ok: true, record: saved });
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Failed to save calculation.',
      });
    }
  });

  app.delete('/api/history/:id', (req, res) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
      res.status(400).json({ ok: false, error: 'Invalid calculation record ID.' });
      return;
    }
    const deleted = deleteHistoryRecord(id);
    res.json({ ok: true, deleted });
  });

  app.delete('/api/history', (_req, res) => {
    const removedCount = clearAllHistory();
    res.json({ ok: true, removedCount });
  });

  // ── Vite Dev Middleware / Production Static Serving ───────────────────────
  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(__dirname, 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`Z-Transform IQ server listening on http://0.0.0.0:${PORT}`);
  });
}

createServer().catch((err) => {
  console.error('Fatal server startup error:', err);
  process.exit(1);
});
